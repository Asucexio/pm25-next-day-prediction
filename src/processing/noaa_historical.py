"""Historical NOAA GHCNh weather processing (Week 2, Task A).

Reads the pipe-separated GHCNh station files for 2022-2024, parses UTC
timestamps, decodes the weather variables, applies the documented
source-dependent quality-code rules from the NCEI GHCNh documentation
(Table 3), handles missing-value conventions and invalid wind directions,
and produces cleaned observations plus quality/exclusion reports.

Output files
------------
data/processed/hourly/noaa_weather_historical.csv
data/processed/hourly/noaa_weather_historical.parquet
data/quality_reports/noaa_weather_quality_report.md
data/quality_reports/noaa_excluded_values.csv
data/quality_reports/noaa_qc_source_combinations.csv
data/quality_reports/noaa_processing_summary.json
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from typing import Any, Sequence

import numpy as np
import pandas as pd

from src.config import (
    ICAO_LEGACY_ACCEPT,
    ICAO_LEGACY_REJECT,
    ICAO_LEGACY_SOURCES,
    NCEI_LEGACY_ACCEPT,
    NCEI_LEGACY_REJECT,
    NCEI_LEGACY_SOURCES,
    NOAA_EXCLUSIONS_CSV,
    NOAA_QC_COMBINATIONS_CSV,
    NOAA_REPORT_MD,
    NOAA_STATION_ID,
    NOAA_SUMMARY_JSON,
    NOAA_RAW_DIR,
    WEATHER_HOURLY_CSV,
    WEATHER_HOURLY_PARQUET,
    WEATHER_OUTPUT_COLUMNS,
    WEATHER_VARIABLES,
    WIND_MEASUREMENT_CALM,
    WIND_MEASUREMENT_VARIABLE,
    WIND_VARIABLE_SOURCE,
    noaa_raw_file,
)
from src.logging_config import configure_logging
from src.storage import write_csv, write_csv_and_parquet
from src.utils import write_json

logger = logging.getLogger(__name__)

_QC_REJECT_LABELS = {
    # NCEI legacy source codes
    "2": "qc_suspect",
    "6": "qc_suspect_ncei_source",
    "3": "qc_erroneous",
    "7": "qc_erroneous_ncei_source",
    # ICAO legacy source codes
    "5": "qc_removed",
}


# ---------------------------------------------------------------------------
# Reading raw PSV files
# ---------------------------------------------------------------------------
def required_raw_columns() -> list[str]:
    """Return the raw GHCNh columns needed by the processor."""
    columns = ["STATION", "Station_name", "DATE"]
    for variable in WEATHER_VARIABLES:
        col = variable.source_column
        columns.extend([col, f"{col}_Quality_Code", f"{col}_Source_Code"])
    columns.append(f"{WIND_VARIABLE_SOURCE}_Measurement_Code")
    return columns


def read_noaa_psv(path: Path) -> pd.DataFrame:
    """Read required columns of a GHCNh PSV file as raw strings.

    Strings are preserved exactly (``keep_default_na=False`` so blank fields
    stay as ``""`` rather than being silently converted to NaN).  Missing
    columns raise a clear error instead of being ignored.
    """
    if not path.exists():
        raise FileNotFoundError(f"NOAA GHCNh file not found: {path}")

    header = pd.read_csv(path, sep="|", nrows=0).columns.tolist()
    needed = required_raw_columns()
    missing = [col for col in needed if col not in header]
    if missing:
        raise ValueError(f"{path.name} is missing required GHCNh columns: {missing}")

    frame = pd.read_csv(
        path,
        sep="|",
        usecols=needed,
        dtype=str,
        keep_default_na=False,
        na_values=[],
        low_memory=False,
    )
    for column in needed:
        frame[column] = frame[column].fillna("").astype(str).str.strip()
    logger.info("Read %d raw GHCNh rows from %s", len(frame), path.name)
    return frame


# ---------------------------------------------------------------------------
# Quality-code policy (GHCNh Table 3, code varies by source)
# ---------------------------------------------------------------------------
@lru_cache(maxsize=None)
def classify_quality(source_code: str, quality_code: str) -> tuple[bool, str]:
    """Decide whether a value passes the documented GHCNh quality code.

    Returns ``(accepted, reason)``.  The mapping follows GHCNh Documentation
    Section VI, Table 3 ("QC (code varies by source)").

    * Sources 313/314/315/322/335/343/344/346: legacy NCEI codes.
      0/1/4/5/9 pass or pass gross limits; A/U/P/I/M/R are documented
      accepted/edited/calculated values; 2/3/6/7 are suspect/erroneous.
    * Sources 220/221/222/223/347/348: legacy ICAO codes.
      0/1/4 accepted (not checked/good/calculated); 2/3/5 suspect,
      erroneous or removed.
    * Blank quality codes are not defined for these sources in Table 3, so
      the value is retained but flagged as unverified.
    * Unknown source codes cannot be interpreted because QC meanings are
      source-dependent; the value is retained and flagged for review.
    """
    source = (source_code or "").strip().upper()
    quality = (quality_code or "").strip().upper()

    if quality == "":
        return True, "blank_qc_retained"

    if source in NCEI_LEGACY_SOURCES:
        if quality in NCEI_LEGACY_ACCEPT:
            return True, "qc_passed"
        if quality in NCEI_LEGACY_REJECT:
            return False, _QC_REJECT_LABELS.get(quality, "qc_rejected")
        return True, "qc_unrecognized_retained"

    if source in ICAO_LEGACY_SOURCES:
        if quality in ICAO_LEGACY_ACCEPT:
            return True, "qc_passed"
        if quality in ICAO_LEGACY_REJECT:
            return False, _QC_REJECT_LABELS.get(quality, "qc_rejected")
        return True, "qc_unrecognized_retained"

    return True, "unknown_source_retained"


def _is_unverified_reason(reason: str) -> bool:
    return reason.endswith("_retained")


# ---------------------------------------------------------------------------
# Cleaning
# ---------------------------------------------------------------------------
@dataclass
class NoaaProcessingResult:
    """Cleaned weather data plus audit tables and summary statistics."""

    weather: pd.DataFrame
    exclusions: pd.DataFrame
    qc_combinations: pd.DataFrame
    summary: dict[str, Any]


def summarize_intervals(datetimes: pd.Series) -> dict[str, Any]:
    """Summarise actual observation spacing (never assume continuously hourly)."""
    series = pd.to_datetime(pd.Series(datetimes), utc=True, errors="coerce").dropna().sort_values()
    if series.empty:
        return {"observations": 0}

    diffs_min = series.diff().dt.total_seconds().div(60).dropna()
    top = diffs_min.value_counts().head(10)
    return {
        "observations": int(len(series)),
        "first_datetime_utc": series.iloc[0].isoformat(),
        "last_datetime_utc": series.iloc[-1].isoformat(),
        "intervals_counted": int(len(diffs_min)),
        "top_intervals_minutes": [
            {"interval_minutes": float(minutes), "count": int(count)}
            for minutes, count in top.items()
        ],
        "interval_minutes": {
            "min": float(diffs_min.min()) if not diffs_min.empty else None,
            "p50": float(diffs_min.quantile(0.50)) if not diffs_min.empty else None,
            "p90": float(diffs_min.quantile(0.90)) if not diffs_min.empty else None,
            "p95": float(diffs_min.quantile(0.95)) if not diffs_min.empty else None,
            "p99": float(diffs_min.quantile(0.99)) if not diffs_min.empty else None,
            "max": float(diffs_min.max()) if not diffs_min.empty else None,
        },
        "intervals_le_60min": int((diffs_min <= 60).sum()),
        "gaps_gt_60min": int((diffs_min > 60).sum()),
        "gaps_gt_6h": int((diffs_min > 360).sum()),
        "gaps_gt_24h": int((diffs_min > 1440).sum()),
    }


def _add_exclusion(
    records: list[dict[str, Any]],
    datetime_value: Any,
    variable: str,
    raw_value: Any,
    source_code: str,
    quality_code: str,
    measurement_code: str,
    reason: str,
    action: str,
) -> None:
    records.append(
        {
            "datetime_utc": datetime_value,
            "variable": variable,
            "raw_value": raw_value,
            "source_code": source_code,
            "quality_code": quality_code,
            "measurement_code": measurement_code,
            "reason": reason,
            "action": action,
        }
    )


def clean_noaa_frame(
    raw: pd.DataFrame,
    source_file: str = "",
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Clean one raw GHCNh DataFrame.

    Returns ``(weather, exclusions, qc_combinations)``.  Individual suspect
    or missing values are set to missing (NaN); entire rows are only removed
    when the timestamp is invalid or duplicated.
    """
    work = raw.copy()
    exclusions: list[dict[str, Any]] = []
    qc_records: list[dict[str, Any]] = []

    # -- Timestamps ---------------------------------------------------------
    raw_dates = work["DATE"].astype(str).str.strip()
    work["datetime_utc"] = pd.to_datetime(
        raw_dates, format="ISO8601", utc=True, errors="coerce"
    )
    invalid_time = work["datetime_utc"].isna()
    for idx in work.index[invalid_time]:
        _add_exclusion(
            exclusions,
            None,
            "(timestamp)",
            raw_dates.loc[idx],
            "",
            "",
            "",
            "invalid_timestamp",
            "row_removed",
        )
    if invalid_time.any():
        logger.warning("Removed %d rows with invalid timestamps", int(invalid_time.sum()))
    work = work.loc[~invalid_time].copy()

    work = work.sort_values("datetime_utc", kind="mergesort")
    duplicated = work["datetime_utc"].duplicated(keep="first")
    for idx in work.index[duplicated]:
        _add_exclusion(
            exclusions,
            work.at[idx, "datetime_utc"].isoformat(),
            "(row)",
            str(work.at[idx, "DATE"]),
            "",
            "",
            "",
            "duplicate_timestamp",
            "row_removed",
        )
    if duplicated.any():
        logger.warning("Removed %d duplicate-timestamp rows", int(duplicated.sum()))
    work = work.loc[~duplicated].copy().reset_index(drop=True)

    n = len(work)
    datetime_strings = work["datetime_utc"].dt.strftime("%Y-%m-%dT%H:%M:%SZ").tolist()
    wind_measurement = (
        work[f"{WIND_VARIABLE_SOURCE}_Measurement_Code"].str.strip().str.upper().tolist()
        if f"{WIND_VARIABLE_SOURCE}_Measurement_Code" in work.columns
        else [""] * n
    )

    output: dict[str, Any] = {
        "station_id": work["STATION"].iloc[0] if n else "",
        "station_name": work["Station_name"].iloc[0] if n else "",
        "datetime_utc": work["datetime_utc"],
    }

    # -- Each weather variable ---------------------------------------------
    for variable in WEATHER_VARIABLES:
        col = variable.source_column
        raw_values = work[col].str.strip().tolist()
        source_values = work[f"{col}_Source_Code"].str.strip().str.upper().tolist()
        quality_values = work[f"{col}_Quality_Code"].str.strip().str.upper().tolist()
        if col == WIND_VARIABLE_SOURCE:
            measurement_values = wind_measurement
        else:
            measurement_values = [""] * n

        clean_values = np.full(n, np.nan, dtype="float64")

        for i in range(n):
            raw_value = raw_values[i]
            source_code = source_values[i]
            quality_code = quality_values[i]
            measurement_code = measurement_values[i]

            if raw_value == "":
                # Blank = not reported in GHCNh; not an exclusion.
                continue

            # Parse numeric value.
            try:
                numeric = float(raw_value)
            except ValueError:
                _add_exclusion(
                    exclusions, datetime_strings[i], col, raw_value, source_code,
                    quality_code, measurement_code, "non_numeric_value", "value_set_missing",
                )
                qc_records.append(
                    {"variable": col, "source_code": source_code or "(blank)",
                     "quality_code": quality_code or "(blank)", "decision": "rejected_value",
                     "reason": "non_numeric_value"}
                )
                continue

            # GHCNh missing-value sentinels (documented for legacy/source data).
            if variable.sentinel_values and any(numeric == s for s in variable.sentinel_values):
                _add_exclusion(
                    exclusions, datetime_strings[i], col, raw_value, source_code,
                    quality_code, measurement_code, "missing_value_sentinel", "value_set_missing",
                )
                qc_records.append(
                    {"variable": col, "source_code": source_code or "(blank)",
                     "quality_code": quality_code or "(blank)", "decision": "rejected_value",
                     "reason": "missing_value_sentinel"}
                )
                continue

            # Value-based invalidation (wind direction 999 is not a bearing).
            if variable.invalid_values and any(numeric == s for s in variable.invalid_values):
                reason = (
                    "invalid_wind_direction_999_not_a_bearing"
                    if col == WIND_VARIABLE_SOURCE
                    else "invalid_value"
                )
                _add_exclusion(
                    exclusions, datetime_strings[i], col, raw_value, source_code,
                    quality_code, measurement_code, reason, "value_set_missing",
                )
                qc_records.append(
                    {"variable": col, "source_code": source_code or "(blank)",
                     "quality_code": quality_code or "(blank)", "decision": "rejected_value",
                     "reason": reason}
                )
                continue

            # Source-dependent quality-code check.
            accepted, qc_reason = classify_quality(source_code, quality_code)
            if not accepted:
                _add_exclusion(
                    exclusions, datetime_strings[i], col, raw_value, source_code,
                    quality_code, measurement_code, qc_reason, "value_set_missing",
                )
                qc_records.append(
                    {"variable": col, "source_code": source_code or "(blank)",
                     "quality_code": quality_code or "(blank)", "decision": "rejected_quality",
                     "reason": qc_reason}
                )
                continue

            # Broad physical range sanity check (not an official QC flag).
            if not variable.numeric_range_ok(numeric):
                _add_exclusion(
                    exclusions, datetime_strings[i], col, raw_value, source_code,
                    quality_code, measurement_code, "out_of_physical_range",
                    "value_set_missing",
                )
                qc_records.append(
                    {"variable": col, "source_code": source_code or "(blank)",
                     "quality_code": quality_code or "(blank)", "decision": "rejected_value",
                     "reason": "out_of_physical_range"}
                )
                continue

            clean_values[i] = numeric
            decision = "retained_unverified" if _is_unverified_reason(qc_reason) else "accepted"
            qc_records.append(
                {"variable": col, "source_code": source_code or "(blank)",
                 "quality_code": quality_code or "(blank)", "decision": decision,
                 "reason": qc_reason}
            )

        output[variable.output_column] = clean_values

    # -- Wind direction status ---------------------------------------------
    direction = output["wind_direction_deg"]
    status = np.where(
        ~np.isnan(direction),
        "valid",
        np.where(
            pd.Series(wind_measurement).eq(WIND_MEASUREMENT_CALM).to_numpy(),
            "calm",
            np.where(
                pd.Series(wind_measurement).eq(WIND_MEASUREMENT_VARIABLE).to_numpy(),
                "variable",
                "missing",
            ),
        ),
    )
    output["wind_direction_status"] = status
    # Blank measurement codes are stored as missing (None) so that CSV and
    # Parquet preserve the same null semantics.
    output["wind_measurement_code"] = [value if value else None for value in wind_measurement]

    weather = pd.DataFrame(output, columns=WEATHER_OUTPUT_COLUMNS)

    exclusions_df = pd.DataFrame(
        exclusions,
        columns=[
            "datetime_utc", "variable", "raw_value", "source_code",
            "quality_code", "measurement_code", "reason", "action",
        ],
    )
    qc_df = pd.DataFrame(
        qc_records,
        columns=["variable", "source_code", "quality_code", "decision", "reason"],
    )
    return weather, exclusions_df, qc_df


# ---------------------------------------------------------------------------
# Whole-dataset processing
# ---------------------------------------------------------------------------
def process_noaa_files(
    files: Sequence[Path],
    output_csv: Path = WEATHER_HOURLY_CSV,
    output_parquet: Path = WEATHER_HOURLY_PARQUET,
    exclusions_csv: Path = NOAA_EXCLUSIONS_CSV,
    qc_combinations_csv: Path = NOAA_QC_COMBINATIONS_CSV,
    report_md: Path = NOAA_REPORT_MD,
    summary_json: Path = NOAA_SUMMARY_JSON,
    write_outputs: bool = True,
) -> NoaaProcessingResult:
    """Process all GHCNh PSV files and optionally write outputs/reports."""
    if not files:
        raise ValueError("No NOAA GHCNh files were provided.")

    frames: list[pd.DataFrame] = []
    exclusions_parts: list[pd.DataFrame] = []
    qc_parts: list[pd.DataFrame] = []
    file_summaries: list[dict[str, Any]] = []
    raw_rows_total = 0

    for path in files:
        raw = read_noaa_psv(path)
        raw_rows_total += len(raw)
        cleaned, excluded, qc = clean_noaa_frame(raw, source_file=path.name)
        # Year-level timing summary from the raw valid timestamps.
        raw_dates = pd.to_datetime(
            raw["DATE"], format="ISO8601", utc=True, errors="coerce"
        )
        valid_dates = raw_dates.dropna().drop_duplicates()
        year = int(valid_dates.dt.year.mode().iloc[0]) if not valid_dates.empty else None
        intervals = summarize_intervals(valid_dates)
        days = valid_dates.dt.normalize().nunique()
        days_in_year = int(pd.Timestamp(year=year, month=12, day=31).day_of_year) if year else None
        distinct_hours = int(valid_dates.dt.floor("h").nunique())
        per_day = valid_dates.groupby(valid_dates.dt.date).size() if len(valid_dates) else pd.Series(dtype=int)
        file_summaries.append(
            {
                "file": path.name,
                "year": year,
                "raw_rows": int(len(raw)),
                "invalid_timestamp_rows": int(raw_dates.isna().sum()),
                "duplicate_timestamp_rows": int(raw_dates.dropna().duplicated().sum()),
                "valid_rows": int(len(cleaned)),
                "interval_summary": intervals,
                "days_with_observations": int(days),
                "days_in_year": days_in_year,
                "day_coverage_percent": round(100.0 * days / days_in_year, 2) if days_in_year else None,
                "distinct_hours_with_observations": distinct_hours,
                "year_hours": days_in_year * 24 if days_in_year else None,
                "hour_coverage_percent": round(100.0 * distinct_hours / (days_in_year * 24), 2) if days_in_year else None,
                "observations_per_day": {
                    "mean": float(per_day.mean()) if len(per_day) else None,
                    "median": float(per_day.median()) if len(per_day) else None,
                    "min": int(per_day.min()) if len(per_day) else None,
                    "max": int(per_day.max()) if len(per_day) else None,
                },
            }
        )
        frames.append(cleaned)
        if not excluded.empty:
            exclusions_parts.append(excluded)
        if not qc.empty:
            qc_parts.append(qc)

    weather = pd.concat(frames, ignore_index=True).sort_values("datetime_utc", kind="mergesort").reset_index(drop=True)
    exclusions_df = (
        pd.concat(exclusions_parts, ignore_index=True)
        if exclusions_parts
        else pd.DataFrame(
            columns=[
                "datetime_utc", "variable", "raw_value", "source_code",
                "quality_code", "measurement_code", "reason", "action",
            ]
        )
    )
    qc_all = (
        pd.concat(qc_parts, ignore_index=True)
        if qc_parts
        else pd.DataFrame(columns=["variable", "source_code", "quality_code", "decision", "reason"])
    )

    # Quality-code combination table (counts by variable/source/quality/decision).
    qc_combinations = (
        qc_all.groupby(
            ["variable", "source_code", "quality_code", "decision", "reason"], dropna=False
        )
        .size()
        .reset_index(name="records")
        .sort_values(["variable", "records"], ascending=[True, False])
        .reset_index(drop=True)
    )

    # Global duplicates across files (e.g. if a year boundary overlapped).
    cross_file_duplicates = int(weather["datetime_utc"].duplicated().sum())
    if cross_file_duplicates:
        logger.warning("Removing %d duplicate timestamps across input files", cross_file_duplicates)
        dup_mask = weather["datetime_utc"].duplicated(keep="first")
        extra = pd.DataFrame(
            {
                "datetime_utc": weather.loc[dup_mask, "datetime_utc"].dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "variable": "(row)",
                "raw_value": "",
                "source_code": "",
                "quality_code": "",
                "measurement_code": "",
                "reason": "duplicate_timestamp_across_files",
                "action": "row_removed",
            }
        )
        exclusions_df = pd.concat([exclusions_df, extra], ignore_index=True)
        weather = weather.loc[~dup_mask].reset_index(drop=True)

    # -- Summary statistics -------------------------------------------------
    n_out = len(weather)
    variable_summary: dict[str, Any] = {}
    for variable in WEATHER_VARIABLES:
        col = variable.source_column
        out_col = variable.output_column
        var_qc = qc_all[qc_all["variable"] == col]
        raw_nonblank = int(len(var_qc))
        blank_missing = int(n_out - raw_nonblank)
        valid = int(weather[out_col].notna().sum())
        excluded = int(raw_nonblank - valid)
        reasons = (
            var_qc[var_qc["decision"].isin(["rejected_quality", "rejected_value"])]["reason"]
            .value_counts()
            .to_dict()
        )
        retained_unverified = int((var_qc["decision"] == "retained_unverified").sum())
        variable_summary[out_col] = {
            "source_column": col,
            "unit": variable.unit,
            "raw_nonblank_values": raw_nonblank,
            "raw_blank_missing": blank_missing,
            "valid_values": valid,
            "excluded_values": excluded,
            "excluded_by_reason": {str(k): int(v) for k, v in reasons.items()},
            "retained_with_unverified_qc": retained_unverified,
            "missing_percent_in_output": round(100.0 * (n_out - valid) / n_out, 3) if n_out else None,
        }

    # Physical consistency check: dew point should not exceed air temperature.
    both = weather[["temperature_c", "dew_point_c"]].dropna()
    dewpoint_gt_temp = int((both["dew_point_c"] > both["temperature_c"] + 0.5).sum())

    interval_overall = summarize_intervals(weather["datetime_utc"])
    exclusions_by_reason = exclusions_df["reason"].value_counts().to_dict()

    summary: dict[str, Any] = {
        "station_id": weather["station_id"].iloc[0] if n_out else "",
        "station_name": weather["station_name"].iloc[0] if n_out else "",
        "files": file_summaries,
        "source_files": [str(p) for p in files],
        "totals": {
            "raw_rows": raw_rows_total,
            "invalid_timestamp_rows_removed": int((exclusions_df["reason"] == "invalid_timestamp").sum()),
            "duplicate_timestamp_rows_removed": int(
                exclusions_df["reason"].astype(str).str.startswith("duplicate_timestamp").sum()
            ),
            "output_rows": n_out,
            "excluded_values_total": int(
                exclusions_df["action"].eq("value_set_missing").sum()
            ),
            "exclusion_rows_total": int(len(exclusions_df)),
            "retained_unverified_values_total": int((qc_all["decision"] == "retained_unverified").sum()),
        },
        "variables": variable_summary,
        "exclusions_by_reason": {str(k): int(v) for k, v in exclusions_by_reason.items()},
        "wind_direction_status": {
            str(k): int(v) for k, v in weather["wind_direction_status"].value_counts().items()
        },
        "consistency_checks": {
            "dew_point_exceeds_temperature_by_more_than_0_5c": dewpoint_gt_temp,
        },
        "overall_interval_summary": interval_overall,
        "coverage_note": (
            "GHCNh observations are synoptic/hourly reports at irregular minutes "
            "(mostly 60, 8 and 52 minute spacing at this station). The dataset is "
            "NOT continuous hourly coverage."
        ),
    }

    result = NoaaProcessingResult(
        weather=weather,
        exclusions=exclusions_df,
        qc_combinations=qc_combinations,
        summary=summary,
    )

    if write_outputs:
        write_csv_and_parquet(weather, output_csv, output_parquet)
        write_csv(exclusions_df, exclusions_csv)
        write_csv(qc_combinations, qc_combinations_csv)
        write_json(summary, summary_json)
        report_md.parent.mkdir(parents=True, exist_ok=True)
        report_md.write_text(render_noaa_report(summary, qc_combinations), encoding="utf-8")
        logger.info("Wrote NOAA quality report: %s", report_md)

    return result


# ---------------------------------------------------------------------------
# Markdown report
# ---------------------------------------------------------------------------
def _fmt(value: Any, digits: int = 2) -> str:
    if value is None:
        return "n/a"
    if isinstance(value, float):
        return f"{value:.{digits}f}"
    return str(value)


def render_noaa_report(summary: dict[str, Any], qc_combinations: pd.DataFrame) -> str:
    """Render a concise, human-readable NOAA processing quality report."""
    lines: list[str] = []
    lines.append("# NOAA GHCNh Historical Weather Quality Report")
    lines.append("")
    lines.append(f"- Station: `{summary['station_id']}` ({summary['station_name']})")
    lines.append(f"- Output rows: **{summary['totals']['output_rows']:,}**")
    lines.append(f"- Raw rows read: {summary['totals']['raw_rows']:,}")
    lines.append(
        "- Rule source: NCEI GHCNh Documentation, Section IV Table 1 (units) and "
        "Section VI Table 3 (quality codes vary by source). Reference copy: "
        "`docs/references/ghcnh_DOCUMENTATION.pdf`."
    )
    lines.append("")
    lines.append("## Important coverage note")
    lines.append("")
    lines.append(
        "GHCNh observations are synoptic/hourly reports recorded at irregular minutes "
        "(mostly 60, 8 and 52 minute spacing at this station). **This dataset is not "
        "continuous hourly coverage.** Coverage figures below describe actual "
        "observation timestamps."
    )
    lines.append("")
    lines.append("## Input files, records and actual temporal coverage")
    lines.append("")
    lines.append(
        "| File | Year | Raw rows | Invalid timestamps | Duplicate timestamps | Valid rows | "
        "Days with obs | Day coverage % | Distinct hours | Hour coverage % | Obs/day median | Max gap (min) |"
    )
    lines.append("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for f in summary["files"]:
        iv = f["interval_summary"]
        lines.append(
            f"| `{f['file']}` | {f['year']} | {f['raw_rows']:,} | {f['invalid_timestamp_rows']} | "
            f"{f['duplicate_timestamp_rows']} | {f['valid_rows']:,} | {f['days_with_observations']} | "
            f"{_fmt(f['day_coverage_percent'])} | {f['distinct_hours_with_observations']:,} | "
            f"{_fmt(f['hour_coverage_percent'])} | {_fmt(f['observations_per_day']['median'], 1)} | "
            f"{_fmt(iv['interval_minutes']['max'], 1)} |"
        )
    lines.append("")
    lines.append("### Overall observation intervals")
    lines.append("")
    iv = summary["overall_interval_summary"]
    lines.append(
        f"- Observations: {iv['observations']:,}; first: `{iv['first_datetime_utc']}`; "
        f"last: `{iv['last_datetime_utc']}`"
    )
    lines.append(
        f"- Interval minutes: min {_fmt(iv['interval_minutes']['min'])}, "
        f"median {_fmt(iv['interval_minutes']['p50'])}, p95 {_fmt(iv['interval_minutes']['p95'])}, "
        f"max {_fmt(iv['interval_minutes']['max'])}"
    )
    lines.append(
        f"- Gaps > 60 min: {iv['gaps_gt_60min']:,}; > 6 h: {iv['gaps_gt_6h']:,}; "
        f"> 24 h: {iv['gaps_gt_24h']:,}"
    )
    lines.append("")
    lines.append("Most common intervals (minutes):")
    lines.append("")
    lines.append("| Interval (min) | Count |")
    lines.append("|---:|---:|")
    for item in iv["top_intervals_minutes"][:6]:
        lines.append(f"| {_fmt(item['interval_minutes'], 1)} | {item['count']:,} |")
    lines.append("")
    lines.append("## Cleaning rules applied")
    lines.append("")
    lines.append("1. **Timestamps** are parsed from the GHCNh `DATE` column (UTC, ISO 8601).")
    lines.append("2. **Blank cells** in GHCNh mean the variable was not reported -> missing (`NaN`), not an error.")
    lines.append("3. **Quality codes are evaluated per source code** using Table 3 of the GHCNh documentation:")
    lines.append("   - Legacy NCEI sources (313, 314, 315, 322, 335, **343**, 344, 346): "
                 "accepted 0, 1, 4, 5, 9, A, U, P, I, M, R; rejected 2, 3, 6, 7 (suspect/erroneous).")
    lines.append("   - Legacy ICAO sources (220, 221, 222, **223**, 347, 348): "
                 "accepted 0, 1, 4; rejected 2, 3, 5 (suspect/erroneous/removed).")
    lines.append("   - Blank quality codes are not defined for these sources in Table 3. Reported "
                 "values with a blank code are retained and counted as *unverified* (`retained_unverified`).")
    lines.append("   - Unknown source codes are retained and flagged for review because QC meanings are source-dependent.")
    lines.append("4. **Documented missing-value sentinels** (e.g. 9999/99999/-9999) are treated as missing; none "
                 "were present for this station except the wind-direction sentinel below.")
    lines.append("5. **Wind direction 999** is not a valid compass bearing. It occurs at this station with measurement "
                 "codes C (calm), V (variable) and some N reports. The direction value is set to missing; the "
                 "corresponding wind speed (including 0 m/s for calm) is preserved. A `wind_direction_status` column "
                 "records `valid`, `calm`, `variable` or `missing`.")
    lines.append("6. **Physical range checks** (broad guard rails, not official QC): temperature/dew point -90..60 °C; "
                 "station pressure 500..1100 hPa; sea-level pressure and altimeter 870..1085 hPa; wind speed 0..120 m/s; "
                 "wind direction 0..360 degrees.")
    lines.append("7. Values of exactly 999.0 hPa for sea-level pressure were **not** filtered: inspection showed they are "
                 "legitimate measurements embedded in a continuous pressure trace with passing QC.")
    lines.append("8. Suspect/invalid values are set to missing individually; rows are preserved. Only rows with invalid "
                 "or duplicate timestamps are removed.")
    lines.append("")
    lines.append("## Per-variable summary")
    lines.append("")
    lines.append("| Output column | Unit | Raw non-blank | Blank (not reported) | Valid | Excluded | Missing % of output | Unverified retained |")
    lines.append("|---|---|---:|---:|---:|---:|---:|---:|")
    for out_col, info in summary["variables"].items():
        lines.append(
            f"| `{out_col}` | {info['unit']} | {info['raw_nonblank_values']:,} | {info['raw_blank_missing']:,} | "
            f"{info['valid_values']:,} | {info['excluded_values']:,} | {_fmt(info['missing_percent_in_output'])} | "
            f"{info['retained_with_unverified_qc']:,} |"
        )
    lines.append("")
    lines.append("## Exclusions by reason")
    lines.append("")
    lines.append("| Reason | Records |")
    lines.append("|---|---:|")
    for reason, count in sorted(summary["exclusions_by_reason"].items(), key=lambda kv: -kv[1]):
        lines.append(f"| `{reason}` | {count:,} |")
    lines.append("")
    lines.append(
        f"Total variable values excluded (set to missing): **{summary['totals']['excluded_values_total']:,}**. "
        f"Excluded rows (invalid/duplicate timestamps): "
        f"{summary['totals']['invalid_timestamp_rows_removed'] + summary['totals']['duplicate_timestamp_rows_removed']}."
    )
    lines.append("")
    lines.append("### Excluded values per variable")
    lines.append("")
    lines.append("| Output column | Excluded values | Reasons |")
    lines.append("|---|---:|---|")
    for out_col, info in summary["variables"].items():
        if info["excluded_values"]:
            reasons = ", ".join(f"`{k}`: {v:,}" for k, v in info["excluded_by_reason"].items())
            lines.append(f"| `{out_col}` | {info['excluded_values']:,} | {reasons} |")
        else:
            lines.append(f"| `{out_col}` | 0 | - |")
    lines.append("")
    lines.append("## Quality-code / source-code combinations")
    lines.append("")
    lines.append(
        "Each row is read as `source_code` + `quality_code` + decision. Full machine-readable "
        "table: `data/quality_reports/noaa_qc_source_combinations.csv`."
    )
    lines.append("")
    for variable in WEATHER_VARIABLES:
        subset = qc_combinations[qc_combinations["variable"] == variable.source_column]
        if subset.empty:
            continue
        lines.append(f"### {variable.source_column}")
        lines.append("")
        lines.append("| Source code | Quality code | Decision | Reason | Records |")
        lines.append("|---|---|---|---|---:|")
        for _, row in subset.iterrows():
            lines.append(
                f"| {row['source_code']} | {row['quality_code']} | {row['decision']} | "
                f"`{row['reason']}` | {int(row['records']):,} |"
            )
        lines.append("")
    lines.append("## Wind direction status")
    lines.append("")
    lines.append("| Status | Records |")
    lines.append("|---|---:|")
    for status, count in sorted(summary["wind_direction_status"].items(), key=lambda kv: -kv[1]):
        lines.append(f"| `{status}` | {count:,} |")
    lines.append("")
    lines.append("## Consistency check")
    lines.append("")
    lines.append(
        "- Rows with dew point exceeding air temperature by more than 0.5 °C: "
        f"**{summary['consistency_checks']['dew_point_exceeds_temperature_by_more_than_0_5c']:,}** "
        "(reported, not removed; supersaturation can occur in raw observations)."
    )
    lines.append("")
    lines.append("## Output files")
    lines.append("")
    lines.append("- `data/processed/hourly/noaa_weather_historical.csv`")
    lines.append("- `data/processed/hourly/noaa_weather_historical.parquet`")
    lines.append("- `data/quality_reports/noaa_excluded_values.csv` (every excluded value and reason)")
    lines.append("- `data/quality_reports/noaa_qc_source_combinations.csv`")
    lines.append("- `data/quality_reports/noaa_processing_summary.json`")
    lines.append("")
    return "\n".join(lines)


def run_default() -> NoaaProcessingResult:
    """Process the configured 2022-2024 GHCNh files with default outputs."""
    files = [noaa_raw_file(year) for year in (2022, 2023, 2024)]
    return process_noaa_files(files)


def main() -> None:
    configure_logging()
    result = run_default()
    totals = result.summary["totals"]
    logger.info(
        "NOAA historical processing complete: raw=%d output=%d excluded_values=%d",
        totals["raw_rows"],
        totals["output_rows"],
        totals["excluded_values_total"],
    )


if __name__ == "__main__":
    main()
