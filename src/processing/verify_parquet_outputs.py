"""Verify CSV/Parquet equivalence for the final historical outputs (Task D/E).

Compares each CSV file with its PyArrow Parquet counterpart, checks that the
Parquet schema preserved the expected column types, and writes the readable
report ``data/quality_reports/parquet_verification.md``.

Verified pairs
--------------
* data/processed/hourly/noaa_weather_historical.csv <-> .parquet
* data/processed/hourly/pm25_weather_historical.csv <-> .parquet
* data/processed/daily/daily_features.csv <-> .parquet
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Sequence

import pandas as pd
import pyarrow.parquet as pq

from src.config import (
    DAILY_FEATURES_CSV,
    DAILY_FEATURES_PARQUET,
    MERGED_HOURLY_CSV,
    MERGED_HOURLY_PARQUET,
    PARQUET_VERIFICATION_MD,
    WEATHER_HOURLY_CSV,
    WEATHER_HOURLY_PARQUET,
)
from src.logging_config import configure_logging
from src.storage import DatasetVerification, verify_csv_parquet, write_verification_report

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class VerificationTarget:
    """One CSV/Parquet dataset pair and its comparison metadata."""

    name: str
    csv_path: Path
    parquet_path: Path
    datetime_columns: tuple[str, ...]
    date_columns: tuple[str, ...]
    key_columns: tuple[str, ...]
    expected_numeric_columns: tuple[str, ...]
    expected_integer_columns: tuple[str, ...]
    expected_string_columns: tuple[str, ...]
    expected_datetime_columns: tuple[str, ...]


VERIFICATION_TARGETS: tuple[VerificationTarget, ...] = (
    VerificationTarget(
        name="noaa_weather_historical",
        csv_path=WEATHER_HOURLY_CSV,
        parquet_path=WEATHER_HOURLY_PARQUET,
        datetime_columns=("datetime_utc",),
        date_columns=(),
        key_columns=("station_id", "datetime_utc"),
        expected_numeric_columns=(
            "temperature_c",
            "dew_point_c",
            "station_pressure_hpa",
            "sea_level_pressure_hpa",
            "altimeter_hpa",
            "wind_speed_ms",
            "wind_direction_deg",
        ),
        expected_integer_columns=(),
        expected_string_columns=(
            "station_id",
            "station_name",
            "wind_direction_status",
            "wind_measurement_code",
        ),
        expected_datetime_columns=("datetime_utc",),
    ),
    VerificationTarget(
        name="pm25_weather_historical",
        csv_path=MERGED_HOURLY_CSV,
        parquet_path=MERGED_HOURLY_PARQUET,
        datetime_columns=("datetime", "weather_datetime_utc"),
        date_columns=(),
        key_columns=("location_id", "datetime"),
        expected_numeric_columns=(
            "lat",
            "lon",
            "pm25",
            "weather_offset_minutes",
            "temperature_c",
            "dew_point_c",
            "station_pressure_hpa",
            "sea_level_pressure_hpa",
            "altimeter_hpa",
            "wind_speed_ms",
            "wind_direction_deg",
        ),
        expected_integer_columns=("location_id",),
        expected_string_columns=(
            "location",
            "pm25_units",
            "wind_direction_status",
            "wind_measurement_code",
        ),
        expected_datetime_columns=("datetime", "weather_datetime_utc"),
    ),
    VerificationTarget(
        name="daily_features",
        csv_path=DAILY_FEATURES_CSV,
        parquet_path=DAILY_FEATURES_PARQUET,
        datetime_columns=(),
        date_columns=("date",),
        key_columns=("location_id", "date"),
        expected_numeric_columns=(
            "pm25_mean",
            "pm25_max",
            "pm25_min",
            "pm25_std",
            "pm25_coverage_fraction",
            "temperature_mean",
            "dew_point_mean",
            "station_pressure_mean",
            "sea_level_pressure_mean",
            "wind_speed_mean",
            "wind_direction_mean_deg",
        ),
        expected_integer_columns=(
            "location_id",
            "pm25_readings",
            "temperature_readings",
            "dew_point_readings",
            "station_pressure_readings",
            "sea_level_pressure_readings",
            "wind_speed_readings",
            "wind_direction_readings",
        ),
        expected_string_columns=("location",),
        expected_datetime_columns=(),
    ),
)


def check_parquet_schema(target: VerificationTarget) -> list[str]:
    """Check the on-disk Parquet schema preserves the intended column types."""
    issues: list[str] = []
    if not target.parquet_path.exists():
        return [f"Parquet file not found: {target.parquet_path}"]

    schema_table = pq.read_table(target.parquet_path, columns=None).schema
    field_types = {field.name: field.type for field in schema_table}

    expected_columns = set(
        target.expected_numeric_columns
        + target.expected_integer_columns
        + target.expected_string_columns
        + target.expected_datetime_columns
    )
    if "date" in target.date_columns:
        expected_columns.add("date")

    for column in target.expected_numeric_columns:
        pa_type = field_types.get(column)
        if pa_type is None:
            issues.append(f"schema missing numeric column '{column}'")
        elif not (
            pd.api.types.is_float_dtype(pa_type.to_pandas_dtype())
            or pd.api.types.is_integer_dtype(pa_type.to_pandas_dtype())
        ):
            issues.append(f"column '{column}' is not numeric in Parquet: {pa_type}")
    for column in target.expected_integer_columns:
        pa_type = field_types.get(column)
        if pa_type is None:
            issues.append(f"schema missing integer column '{column}'")
        elif not pd.api.types.is_integer_dtype(pa_type.to_pandas_dtype()):
            issues.append(f"column '{column}' is not integer in Parquet: {pa_type}")
    for column in target.expected_string_columns:
        pa_type = field_types.get(column)
        if pa_type is None:
            issues.append(f"schema missing text column '{column}'")
        elif not (
            pd.api.types.is_string_dtype(pa_type.to_pandas_dtype())
            or pd.api.types.is_object_dtype(pa_type.to_pandas_dtype())
        ):
            issues.append(f"column '{column}' is not text in Parquet: {pa_type}")
    for column in target.expected_datetime_columns:
        pa_type = field_types.get(column)
        if pa_type is None:
            issues.append(f"schema missing timestamp column '{column}'")
        elif not str(pa_type).startswith("timestamp"):
            issues.append(f"column '{column}' is not timestamp in Parquet: {pa_type}")
    if "date" in target.date_columns:
        pa_type = field_types.get("date")
        if pa_type is None:
            issues.append("schema missing date column 'date'")
        elif "date" not in str(pa_type):
            issues.append(f"column 'date' is not a date/timestamp type in Parquet: {pa_type}")
    return issues


def verify_all_outputs(
    targets: Sequence[VerificationTarget] = VERIFICATION_TARGETS,
    report_path: Path = PARQUET_VERIFICATION_MD,
    write_report: bool = True,
    raise_on_failure: bool = True,
) -> list[DatasetVerification]:
    """Verify every CSV/Parquet pair and write the storage verification report."""
    results: list[DatasetVerification] = []
    for target in targets:
        result = verify_csv_parquet(
            name=target.name,
            csv_path=target.csv_path,
            parquet_path=target.parquet_path,
            datetime_columns=target.datetime_columns,
            date_columns=target.date_columns,
            key_columns=target.key_columns,
            raise_on_failure=False,
        )
        schema_issues = check_parquet_schema(target)
        if schema_issues:
            result.issues.extend(schema_issues)
            result.passed = False
            logger.error(
                "Parquet schema check FAILED for %s: %s",
                target.name,
                "; ".join(schema_issues),
            )
        else:
            logger.info("Parquet schema check PASSED for %s", target.name)
        results.append(result)

    if write_report:
        write_verification_report(results, report_path)
        _append_schema_section(report_path, results, targets)

    failed = [r for r in results if not r.passed]
    if failed and raise_on_failure:
        summary = "; ".join(f"{r.name}: {r.issues}" for r in failed)
        raise AssertionError(f"Parquet verification failed: {summary}")
    return results


def _append_schema_section(
    report_path: Path,
    results: Sequence[DatasetVerification],
    targets: Sequence[VerificationTarget],
) -> None:
    """Append the on-disk PyArrow schema types to the verification report."""
    lines = ["", "## On-disk Parquet schema (PyArrow)", ""]
    for target in targets:
        schema = pq.read_table(target.parquet_path).schema
        lines.append(f"### `{target.name}`")
        lines.append("")
        lines.append("| Column | PyArrow type |")
        lines.append("|---|---|")
        for field in schema:
            lines.append(f"| `{field.name}` | `{field.type}` |")
        lines.append("")
    with report_path.open("a", encoding="utf-8") as handle:
        handle.write("\n".join(lines))


def main() -> None:
    configure_logging()
    results = verify_all_outputs()
    for result in results:
        logger.info(
            "Verification %s: %s (%d rows, max diff %.3g)",
            result.name,
            "PASSED" if result.passed else "FAILED",
            result.csv_rows,
            max(result.max_numeric_diff.values(), default=0.0),
        )


if __name__ == "__main__":
    main()
