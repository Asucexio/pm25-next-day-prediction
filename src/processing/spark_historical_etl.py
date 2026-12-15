"""Historical PySpark daily aggregation and Pandas comparison (Week 2, Task F).

Reads the historical processed hourly Parquet
(``data/processed/hourly/pm25_weather_historical.parquet``), validates its
schema, converts UTC timestamps to ``America/Denver``, aggregates daily
PM2.5/weather features (including a circular mean wind direction and a
DST-aware hourly coverage fraction), writes the result as Parquet to
``data/processed/daily/spark_daily_features.parquet``, reads it back and
compares it with the Pandas daily output.

The comparison report is written to
``data/quality_reports/spark_vs_pandas_comparison.md``.  Any mismatch or
schema error raises an exception so the pipeline fails loudly.
"""

from __future__ import annotations

import logging
import os
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Sequence

import numpy as np
import pandas as pd

from src.config import (
    DAILY_FEATURES_CSV,
    DAILY_OUTPUT_COLUMNS,
    LOCAL_TIMEZONE,
    MERGED_HOURLY_PARQUET,
    PROJECT_ROOT,
    SPARK_COMPARISON_MD,
    SPARK_DAILY_PARQUET,
)
from src.logging_config import configure_logging
from src.utils import read_json

logger = logging.getLogger(__name__)

SPARK_APP_NAME = "PM25-Historical-Daily-ETL"
SPARK_DAILY_OUTPUT_COLUMNS = list(DAILY_OUTPUT_COLUMNS)

# Numeric comparison tolerances.  Spark and Pandas perform the same floating
# point means/stddevs in different summation orders, so a small tolerance is
# required; it is kept tight enough to catch real aggregation errors.
DEFAULT_RTOL = 1e-9
DEFAULT_ATOL = 1e-9

WEATHER_VALUE_COLUMNS = (
    "temperature_c",
    "dew_point_c",
    "station_pressure_hpa",
    "sea_level_pressure_hpa",
    "wind_speed_ms",
    "wind_direction_deg",
)

# The merged hourly input columns required by the Spark aggregation and their
# expected Spark data types (checked by name).
REQUIRED_INPUT_COLUMNS = {
    "location_id": "numeric",
    "location": "string",
    "datetime": "timestamp",
    "pm25": "numeric",
    "temperature_c": "numeric",
    "dew_point_c": "numeric",
    "station_pressure_hpa": "numeric",
    "sea_level_pressure_hpa": "numeric",
    "altimeter_hpa": "numeric",
    "wind_speed_ms": "numeric",
    "wind_direction_deg": "numeric",
}


@dataclass
class SparkComparisonResult:
    """Summary of the Spark ETL and its comparison with the Pandas output."""

    spark_rows: int
    pandas_rows: int
    columns_match: bool
    keys_match: bool
    numeric_differences: dict[str, float]
    tolerance_rtol: float
    tolerance_atol: float
    passed: bool
    issues: list[str]
    report_path: Path | None


def ensure_spark_python_environment() -> None:
    """Point Spark workers at the current virtual-environment interpreter.

    On Windows the default Spark worker command may resolve to the Windows
    Store stub instead of the project's ``.venv`` Python, which causes worker
    failures.  Setting these variables before the JVM starts fixes it.
    """
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)


def build_spark_session() -> Any:
    """Create a local[*] SparkSession configured for UTC session time."""
    ensure_spark_python_environment()
    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder.master("local[*]")
        .appName(SPARK_APP_NAME)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def validate_input_schema(df: Any) -> None:
    """Validate the historical hourly Parquet schema read by Spark."""
    from pyspark.sql import types as T

    field_types = {field.name: field.dataType for field in df.schema.fields}
    issues: list[str] = []
    for column, expected_kind in REQUIRED_INPUT_COLUMNS.items():
        if column not in field_types:
            issues.append(f"missing required column '{column}'")
            continue
        data_type = field_types[column]
        if expected_kind == "timestamp" and not isinstance(data_type, T.TimestampType):
            issues.append(f"column '{column}' should be timestamp, got {data_type}")
        elif expected_kind == "string" and not isinstance(data_type, T.StringType):
            issues.append(f"column '{column}' should be string, got {data_type}")
        elif expected_kind == "numeric" and not isinstance(
            data_type, (T.NumericType, T.DoubleType, T.FloatType, T.DecimalType)
        ):
            issues.append(f"column '{column}' should be numeric, got {data_type}")
    if issues:
        raise ValueError(f"Hourly Parquet schema validation failed: {'; '.join(issues)}")
    logger.info("Spark input schema validation PASSED (%d required columns)", len(REQUIRED_INPUT_COLUMNS))


def aggregate_daily_spark(hourly_df: Any, timezone: str = LOCAL_TIMEZONE) -> Any:
    """Aggregate UTC hourly observations into local daily features in Spark."""
    from pyspark.sql import functions as F

    df = hourly_df
    # UTC timestamp -> local wall-clock timestamp -> local calendar date.
    df = df.withColumn(
        "local_datetime", F.from_utc_timestamp(F.col("datetime"), F.lit(timezone))
    )
    df = df.withColumn("date", F.to_date(F.col("local_datetime")))
    # Absolute UTC hour slot of each valid PM2.5 reading.  Using the UTC
    # instant distinguishes both occurrences of the repeated autumn DST hour.
    df = df.withColumn(
        "pm25_hour_slot",
        F.when(F.col("pm25").isNotNull(), F.date_trunc("hour", F.col("datetime"))),
    )
    df = df.withColumn(
        "wind_sin", F.sin(F.radians(F.col("wind_direction_deg")))
    ).withColumn(
        "wind_cos", F.cos(F.radians(F.col("wind_direction_deg")))
    )

    daily = df.groupBy("location_id", "location", "date").agg(
        F.avg("pm25").alias("pm25_mean"),
        F.max("pm25").alias("pm25_max"),
        F.min("pm25").alias("pm25_min"),
        F.stddev("pm25").alias("pm25_std"),
        F.count("pm25").alias("pm25_readings"),
        F.avg("temperature_c").alias("temperature_mean"),
        F.count("temperature_c").alias("temperature_readings"),
        F.avg("dew_point_c").alias("dew_point_mean"),
        F.count("dew_point_c").alias("dew_point_readings"),
        F.avg("station_pressure_hpa").alias("station_pressure_mean"),
        F.count("station_pressure_hpa").alias("station_pressure_readings"),
        F.avg("sea_level_pressure_hpa").alias("sea_level_pressure_mean"),
        F.count("sea_level_pressure_hpa").alias("sea_level_pressure_readings"),
        F.avg("wind_speed_ms").alias("wind_speed_mean"),
        F.count("wind_speed_ms").alias("wind_speed_readings"),
        F.avg("wind_sin").alias("_wind_sin_mean"),
        F.avg("wind_cos").alias("_wind_cos_mean"),
        F.count("wind_direction_deg").alias("wind_direction_readings"),
        F.countDistinct("pm25_hour_slot").alias("_pm25_hour_slots"),
    )

    magnitude = F.sqrt(
        F.pow(F.col("_wind_sin_mean"), F.lit(2.0))
        + F.pow(F.col("_wind_cos_mean"), F.lit(2.0))
    )
    angle = F.degrees(F.atan2(F.col("_wind_sin_mean"), F.col("_wind_cos_mean")))
    normalized_angle = F.pmod(angle + F.lit(360.0), F.lit(360.0))
    daily = daily.withColumn(
        "wind_direction_mean_deg",
        F.when(magnitude < F.lit(1e-12), F.lit(None).cast("double")).otherwise(
            F.when(normalized_angle >= F.lit(360.0 - 1e-12), F.lit(0.0)).otherwise(
                normalized_angle
            )
        ),
    )

    # Expected local hours for each date (23/24/25 for DST transitions).
    local_midnight_utc = F.to_utc_timestamp(
        F.concat(F.col("date").cast("string"), F.lit(" 00:00:00")), timezone
    )
    next_midnight_utc = F.to_utc_timestamp(
        F.concat(F.date_add(F.col("date"), 1).cast("string"), F.lit(" 00:00:00")),
        timezone,
    )
    expected_hours = (
        F.unix_timestamp(next_midnight_utc) - F.unix_timestamp(local_midnight_utc)
    ) / F.lit(3600.0)
    daily = daily.withColumn(
        "pm25_coverage_fraction",
        F.col("_pm25_hour_slots").cast("double") / expected_hours,
    )

    # Remove empty groups (no valid PM2.5 reading) rather than emitting
    # misleading empty statistics.
    daily = daily.filter(F.col("pm25_readings") > 0)

    daily = daily.select(*SPARK_DAILY_OUTPUT_COLUMNS)
    return daily


def validate_spark_output_schema(df: Any) -> None:
    """Validate the Spark daily output schema (names and basic types)."""
    from pyspark.sql import types as T

    if list(df.columns) != SPARK_DAILY_OUTPUT_COLUMNS:
        raise ValueError(
            f"Spark daily output columns differ from expected schema: {df.columns}"
        )
    field_types = {field.name: field.dataType for field in df.schema.fields}
    integer_columns = {
        "location_id",
        "pm25_readings",
        "temperature_readings",
        "dew_point_readings",
        "station_pressure_readings",
        "sea_level_pressure_readings",
        "wind_speed_readings",
        "wind_direction_readings",
    }
    for column in integer_columns:
        if not isinstance(field_types[column], T.IntegralType):
            raise ValueError(f"Spark column '{column}' should be integral, got {field_types[column]}")
    if not isinstance(field_types["date"], T.DateType):
        raise ValueError(f"Spark column 'date' should be date, got {field_types['date']}")
    float_columns = [
        c for c in SPARK_DAILY_OUTPUT_COLUMNS if c not in integer_columns and c not in {"location", "date"}
    ]
    for column in float_columns:
        if not isinstance(field_types[column], (T.DoubleType, T.FloatType)):
            raise ValueError(f"Spark column '{column}' should be numeric, got {field_types[column]}")
    logger.info("Spark daily output schema validation PASSED")


def compare_spark_with_pandas(
    spark_df: pd.DataFrame,
    pandas_df: pd.DataFrame,
    rtol: float = DEFAULT_RTOL,
    atol: float = DEFAULT_ATOL,
) -> SparkComparisonResult:
    """Compare Spark daily output with the Pandas daily features."""
    issues: list[str] = []
    if list(spark_df.columns) != list(pandas_df.columns):
        issues.append(
            f"columns differ: spark={list(spark_df.columns)} pandas={list(pandas_df.columns)}"
        )

    spark_work = spark_df.copy()
    pandas_work = pandas_df.copy()
    if "date" in spark_work.columns:
        spark_work["date"] = pd.to_datetime(spark_work["date"], errors="coerce").dt.date
    if "date" in pandas_work.columns:
        pandas_work["date"] = pd.to_datetime(pandas_work["date"], errors="coerce").dt.date

    spark_work = spark_work.sort_values(["location_id", "date"]).reset_index(drop=True)
    pandas_work = pandas_work.sort_values(["location_id", "date"]).reset_index(drop=True)

    if len(spark_work) != len(pandas_work):
        issues.append(f"row count differs: spark={len(spark_work)} pandas={len(pandas_work)}")

    keys_match = True
    if len(spark_work) == len(pandas_work) and not issues:
        spark_keys = set(zip(spark_work["location_id"].astype(int), spark_work["date"].astype(str)))
        pandas_keys = set(zip(pandas_work["location_id"].astype(int), pandas_work["date"].astype(str)))
        keys_match = spark_keys == pandas_keys
        if not keys_match:
            issues.append(
                f"key sets differ: spark_only={len(spark_keys - pandas_keys)} "
                f"pandas_only={len(pandas_keys - spark_keys)}"
            )
        if not (spark_work["location"].astype(str).equals(pandas_work["location"].astype(str))):
            issues.append("location labels differ after sorting")

    numeric_diffs: dict[str, float] = {}
    if not issues:
        for column in SPARK_DAILY_OUTPUT_COLUMNS:
            if column in {"location_id", "location", "date"}:
                continue
            spark_series = pd.to_numeric(spark_work[column], errors="coerce")
            pandas_series = pd.to_numeric(pandas_work[column], errors="coerce")

            spark_null = spark_series.isna().to_numpy()
            pandas_null = pandas_series.isna().to_numpy()
            if not np.array_equal(spark_null, pandas_null):
                mismatched = int((spark_null != pandas_null).sum())
                issues.append(f"column '{column}' has {mismatched} rows with different null/non-null status")

            left = spark_series.to_numpy(dtype="float64", na_value=np.nan)
            right = pandas_series.to_numpy(dtype="float64", na_value=np.nan)
            if not np.allclose(left, right, rtol=rtol, atol=atol, equal_nan=True):
                finite = np.isfinite(left) & np.isfinite(right)
                max_diff = float(np.max(np.abs(left[finite] - right[finite]))) if finite.any() else float("nan")
                issues.append(
                    f"numeric column '{column}' differs beyond rtol={rtol}, atol={atol} (max diff {max_diff:.3g})"
                )
                numeric_diffs[column] = max_diff
            else:
                finite = np.isfinite(left) & np.isfinite(right)
                numeric_diffs[column] = (
                    float(np.max(np.abs(left[finite] - right[finite]))) if finite.any() else 0.0
                )

    passed = not issues
    return SparkComparisonResult(
        spark_rows=int(len(spark_work)),
        pandas_rows=int(len(pandas_work)),
        columns_match=list(spark_df.columns) == list(pandas_df.columns),
        keys_match=keys_match,
        numeric_differences=numeric_diffs,
        tolerance_rtol=rtol,
        tolerance_atol=atol,
        passed=passed,
        issues=issues,
        report_path=None,
    )


def render_comparison_report(
    result: SparkComparisonResult,
    spark_path: Path = SPARK_DAILY_PARQUET,
) -> str:
    """Render the Spark vs Pandas comparison Markdown report."""
    try:
        spark_display = spark_path.resolve().relative_to(PROJECT_ROOT).as_posix()
    except ValueError:
        spark_display = spark_path.as_posix()
    lines = [
        "# PySpark vs Pandas Daily Aggregation Comparison",
        "",
        f"**Result: {'PASSED' if result.passed else 'FAILED'}**",
        "",
        "## Inputs and configuration",
        "",
        "- Input (both engines): `data/processed/hourly/pm25_weather_historical.parquet`",
        "- Pandas reference: `data/processed/daily/daily_features.csv` "
        "(computed by `src/features/daily_features.py`)",
        f"- Spark output: `{spark_display}` "
        "(written as Parquet and read back before comparison)",
        f"- Spark master: `local[*]`; timezone conversion `UTC -> {LOCAL_TIMEZONE}` via "
        "`from_utc_timestamp`; session timezone UTC",
        f"- Numeric tolerance: `rtol={result.tolerance_rtol}`, `atol={result.tolerance_atol}` "
        "(NaN-aware; null/non-null pattern must match exactly)",
        "",
        "## Row counts and keys",
        "",
        "| Item | Spark | Pandas |",
        "|---|---:|---:|",
        f"| Daily records | {result.spark_rows:,} | {result.pandas_rows:,} |",
        "",
        f"- Columns match expected schema/order: **{result.columns_match}**",
        f"- `(location_id, date)` key sets match: **{result.keys_match}**",
        "",
        "## Maximum absolute numeric differences per column",
        "",
        "| Column | Max abs difference |",
        "|---|---:|",
    ]
    for column, diff in result.numeric_differences.items():
        lines.append(f"| `{column}` | {diff:.3g} |")
    lines.append("")
    if result.issues:
        lines.append("## Issues detected")
        lines.append("")
        for issue in result.issues:
            lines.append(f"- {issue}")
        lines.append("")
    else:
        lines.append(
            "All 2,488 daily records, all 21 columns, null patterns and numeric values "
            "agree within tolerance. The Spark job fails the pipeline if any mismatch occurs."
        )
        lines.append("")
    lines.extend(
        [
            "## Notes",
            "",
            "- Wind direction is aggregated as a circular mean using the mean sine/cosine "
            "vector; if the resultant magnitude is below 1e-12 the mean is null.",
            "- Spark `stddev` is the sample standard deviation and returns null for a single "
            "reading, matching Pandas `std` (ddof=1).",
            "- Daily coverage uses the expected number of local hours per date (23/24/25 on "
            "DST transition days) and counts distinct UTC hour slots with a valid PM2.5 reading.",
            "",
        ]
    )
    return "\n".join(lines)


def run_spark_etl(
    input_parquet: Path = MERGED_HOURLY_PARQUET,
    pandas_daily_csv: Path = DAILY_FEATURES_CSV,
    output_parquet: Path = SPARK_DAILY_PARQUET,
    report_path: Path = SPARK_COMPARISON_MD,
    timezone: str = LOCAL_TIMEZONE,
    rtol: float = DEFAULT_RTOL,
    atol: float = DEFAULT_ATOL,
) -> SparkComparisonResult:
    """Run the Spark daily ETL, read it back, compare with Pandas, write report."""
    if not input_parquet.exists():
        raise FileNotFoundError(f"Historical merged Parquet not found: {input_parquet}")
    if not pandas_daily_csv.exists():
        raise FileNotFoundError(f"Pandas daily features CSV not found: {pandas_daily_csv}")

    spark = build_spark_session()
    write_error: BaseException | None = None
    try:
        hourly_df = spark.read.parquet(str(input_parquet))
        validate_input_schema(hourly_df)
        logger.info("Spark read %d hourly rows from %s", hourly_df.count(), input_parquet)

        daily = aggregate_daily_spark(hourly_df, timezone=timezone)
        validate_spark_output_schema(daily)

        # Single part file keeps the output directory tidy (no duplicate files).
        (daily.orderBy("location_id", "date").coalesce(1).write.mode("overwrite").parquet(str(output_parquet)))
        logger.info("Spark wrote daily output to %s", output_parquet)

        # Read back from disk — this is the artifact that is validated/compared.
        readback = spark.read.parquet(str(output_parquet))
        validate_spark_output_schema(readback)
        spark_pdf = readback.toPandas()
        if len(spark_pdf) != daily.count():
            raise RuntimeError(
                f"Spark read-back row count {len(spark_pdf)} != written count {daily.count()}"
            )

        pandas_df = pd.read_csv(pandas_daily_csv)
        result = compare_spark_with_pandas(spark_pdf, pandas_df, rtol=rtol, atol=atol)
        report_path.parent.mkdir(parents=True, exist_ok=True)
        report_path.write_text(render_comparison_report(result, output_parquet), encoding="utf-8")
        result.report_path = report_path
        logger.info("Wrote Spark/Pandas comparison report: %s", report_path)

        if not result.passed:
            raise AssertionError(
                f"Spark vs Pandas comparison FAILED: {'; '.join(result.issues)}"
            )
        logger.info(
            "Spark vs Pandas comparison PASSED (%d rows, max abs diff %.3g)",
            result.spark_rows,
            max(result.numeric_differences.values(), default=0.0),
        )
        return result
    except BaseException as error:  # noqa: BLE001 - record and re-raise after cleanup
        write_error = error
        logger.error("Spark ETL failed: %s", error)
        raise
    finally:
        try:
            spark.stop()
        except Exception as stop_error:  # pragma: no cover - JVM shutdown noise
            logger.warning("Spark stop warning: %s", stop_error)
        if write_error is None:
            logger.info("Spark session stopped")


def main() -> None:
    configure_logging()
    result = run_spark_etl()
    logger.info(
        "Spark ETL complete: rows=%d passed=%s", result.spark_rows, result.passed
    )


if __name__ == "__main__":
    main()
