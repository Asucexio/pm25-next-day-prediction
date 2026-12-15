"""CSV and Parquet storage helpers with equivalence verification.

Parquet files are always written with PyArrow.  CSV remains the primary,
human-readable format; Parquet is the typed, columnar format used by the
PySpark ETL and downstream analytics.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from pathlib import Path
from typing import Iterable, Sequence

import numpy as np
import pandas as pd

from src.config import PROJECT_ROOT

logger = logging.getLogger(__name__)

# Sentinel used when comparing string columns that contain missing values.
_NULL_SENTINEL = "__NULL__"


def ensure_parent(path: Path) -> None:
    """Create the parent directory of ``path`` if it does not exist."""
    path.parent.mkdir(parents=True, exist_ok=True)


def write_csv(df: pd.DataFrame, path: Path) -> Path:
    """Write a DataFrame to UTF-8 CSV, creating parent folders."""
    ensure_parent(path)
    df.to_csv(path, index=False, encoding="utf-8")
    logger.info("Wrote CSV: %s (%d rows, %d columns)", path, len(df), len(df.columns))
    return path


def write_parquet(df: pd.DataFrame, path: Path) -> Path:
    """Write a DataFrame to Parquet with PyArrow, creating parent folders."""
    ensure_parent(path)
    df.to_parquet(path, engine="pyarrow", index=False)
    logger.info("Wrote Parquet: %s (%d rows, %d columns)", path, len(df), len(df.columns))
    return path


def write_csv_and_parquet(df: pd.DataFrame, csv_path: Path, parquet_path: Path) -> None:
    """Persist the same DataFrame to CSV and Parquet."""
    write_csv(df, csv_path)
    write_parquet(df, parquet_path)


# ---------------------------------------------------------------------------
# CSV <-> Parquet verification
# ---------------------------------------------------------------------------
@dataclass
class DatasetVerification:
    """Result of comparing a CSV file with its Parquet counterpart."""

    name: str
    csv_path: Path
    parquet_path: Path
    csv_rows: int
    parquet_rows: int
    csv_columns: list[str]
    parquet_columns: list[str]
    passed: bool
    issues: list[str] = field(default_factory=list)
    max_numeric_diff: dict[str, float] = field(default_factory=dict)


def _to_utc(series: pd.Series) -> pd.Series:
    return pd.to_datetime(series, utc=True, errors="coerce")


def _to_iso_date(series: pd.Series) -> pd.Series:
    parsed = pd.to_datetime(series, errors="coerce")
    return parsed.dt.strftime("%Y-%m-%d")


def _compare_series(
    name: str,
    csv_series: pd.Series,
    parquet_series: pd.Series,
    datetime_columns: set[str],
    date_columns: set[str],
    rtol: float,
    atol: float,
) -> tuple[list[str], float | None]:
    """Compare two columns; return (issues, max_abs_diff_for_numeric)."""
    issues: list[str] = []

    if name in datetime_columns:
        left = _to_utc(csv_series)
        right = _to_utc(parquet_series)
        if not left.equals(right):
            mismatches = int((left != right).sum())
            issues.append(f"datetime column '{name}' differs in {mismatches} rows")
        return issues, None

    if name in date_columns:
        left = _to_iso_date(csv_series)
        right = _to_iso_date(parquet_series)
        if not left.equals(right):
            mismatches = int((left != right).sum())
            issues.append(f"date column '{name}' differs in {mismatches} rows")
        return issues, None

    if pd.api.types.is_numeric_dtype(csv_series) and pd.api.types.is_numeric_dtype(parquet_series):
        left = csv_series.to_numpy(dtype="float64", na_value=np.nan)
        right = parquet_series.to_numpy(dtype="float64", na_value=np.nan)
        if not np.allclose(left, right, rtol=rtol, atol=atol, equal_nan=True):
            issues.append(f"numeric column '{name}' differs beyond rtol={rtol}, atol={atol}")
        finite = np.isfinite(left) & np.isfinite(right)
        diff = float(np.nanmax(np.abs(left[finite] - right[finite]))) if finite.any() else 0.0
        return issues, diff

    left = csv_series.astype(object).where(csv_series.notna(), _NULL_SENTINEL).astype(str)
    right = parquet_series.astype(object).where(parquet_series.notna(), _NULL_SENTINEL).astype(str)
    if not left.equals(right):
        mismatches = int((left != right).sum())
        issues.append(f"text column '{name}' differs in {mismatches} rows")
    return issues, None


def verify_csv_parquet(
    name: str,
    csv_path: Path,
    parquet_path: Path,
    datetime_columns: Sequence[str] = (),
    date_columns: Sequence[str] = (),
    key_columns: Sequence[str] = (),
    rtol: float = 1e-9,
    atol: float = 1e-9,
    raise_on_failure: bool = False,
) -> DatasetVerification:
    """Verify that a CSV and a Parquet file contain equivalent data.

    The comparison checks row count, column names/order, timestamp values,
    dates, numeric values (with NaN equality) and text values.
    """
    if not csv_path.exists():
        raise FileNotFoundError(f"CSV file not found: {csv_path}")
    if not parquet_path.exists():
        raise FileNotFoundError(f"Parquet file not found: {parquet_path}")

    csv_df = pd.read_csv(csv_path)
    parquet_df = pd.read_parquet(parquet_path, engine="pyarrow")

    issues: list[str] = []
    if len(csv_df) != len(parquet_df):
        issues.append(f"row count differs: csv={len(csv_df)} parquet={len(parquet_df)}")
    if list(csv_df.columns) != list(parquet_df.columns):
        issues.append(
            f"columns differ: csv={list(csv_df.columns)} parquet={list(parquet_df.columns)}"
        )

    max_diffs: dict[str, float] = {}
    if not issues:
        csv_work = csv_df.copy()
        parquet_work = parquet_df.copy()
        # Align rows by key columns when provided so that ordering differences
        # do not create false mismatches.
        if key_columns:
            sort_cols = list(key_columns)
            if "datetime" in csv_work.columns and "datetime" not in sort_cols:
                sort_cols.append("datetime")
            for frame in (csv_work, parquet_work):
                for col in sort_cols:
                    if col in ("datetime", "weather_datetime_utc", "datetime_utc"):
                        frame[col] = _to_utc(frame[col])
                    elif col == "date":
                        frame[col] = _to_iso_date(frame[col])
            csv_work = csv_work.sort_values(sort_cols, kind="mergesort").reset_index(drop=True)
            parquet_work = parquet_work.sort_values(sort_cols, kind="mergesort").reset_index(drop=True)

        datetime_set = set(datetime_columns)
        date_set = set(date_columns)
        for column in csv_work.columns:
            col_issues, diff = _compare_series(
                column,
                csv_work[column],
                parquet_work[column],
                datetime_set,
                date_set,
                rtol,
                atol,
            )
            issues.extend(col_issues)
            if diff is not None:
                max_diffs[column] = diff

    result = DatasetVerification(
        name=name,
        csv_path=csv_path,
        parquet_path=parquet_path,
        csv_rows=len(csv_df),
        parquet_rows=len(parquet_df),
        csv_columns=list(csv_df.columns),
        parquet_columns=list(parquet_df.columns),
        passed=not issues,
        issues=issues,
        max_numeric_diff=max_diffs,
    )

    if issues:
        logger.error("CSV/Parquet verification FAILED for %s: %s", name, "; ".join(issues))
        if raise_on_failure:
            raise AssertionError(f"CSV/Parquet verification failed for {name}: {issues}")
    else:
        logger.info(
            "CSV/Parquet verification PASSED for %s (%d rows, %d columns)",
            name,
            result.csv_rows,
            len(result.csv_columns),
        )
    return result


def _display_path(path: Path) -> str:
    """Return a project-relative POSIX path when possible, else an absolute path."""
    resolved = path.resolve()
    try:
        return resolved.relative_to(PROJECT_ROOT).as_posix()
    except ValueError:
        return resolved.as_posix()


def verification_report_markdown(results: Iterable[DatasetVerification]) -> str:
    """Render verification results as a readable Markdown report."""
    results = list(results)
    lines = [
        "# CSV and Parquet Storage Verification",
        "",
        "Each final historical output was written to CSV (UTF-8) and Parquet "
        "(PyArrow). The table below compares the data read back from both formats: "
        "row counts, column order, timestamps/dates, numeric values "
        "(rtol = 1e-9, atol = 1e-9, NaN-aware) and text values.",
        "",
        "| Dataset | CSV rows | Parquet rows | Columns | Status | Max numeric difference |",
        "|---|---:|---:|---:|---|---:|",
    ]
    for r in results:
        max_diff = max(r.max_numeric_diff.values(), default=0.0)
        status = "PASSED" if r.passed else "FAILED"
        lines.append(
            f"| `{r.name}` | {r.csv_rows} | {r.parquet_rows} | {len(r.csv_columns)} | {status} | {max_diff:.3g} |"
        )
    lines.append("")
    for r in results:
        if not r.passed:
            lines.append(f"## Issues for `{r.name}`")
            for issue in r.issues:
                lines.append(f"- {issue}")
            lines.append("")
    if all(r.passed for r in results):
        lines.append("All dataset pairs contain equivalent data.")
        lines.append("")
    lines.extend(
        [
            "Files verified:",
            "",
        ]
    )
    for r in results:
        lines.append(
            f"- `{_display_path(r.csv_path)}` <-> `{_display_path(r.parquet_path)}`"
        )
    lines.append("")
    return "\n".join(lines)


def write_verification_report(
    results: Sequence[DatasetVerification], report_path: Path
) -> Path:
    """Write the Markdown storage verification report."""
    ensure_parent(report_path)
    report_path.write_text(verification_report_markdown(results), encoding="utf-8")
    logger.info("Wrote parquet verification report: %s", report_path)
    return report_path
