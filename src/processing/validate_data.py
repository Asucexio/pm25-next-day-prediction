"""Comprehensive data-quality validation and reporting (Week 2, Task D).

Reads the processed historical outputs and produces readable reports in
``data/quality_reports/``:

* ``data_quality_summary.md``          - full narrative quality report
* ``validation_results.json``          - machine-readable checks/results
* ``missing_values.csv``               - missing-value counts/percentages
* ``coverage_by_location.csv``         - observation coverage per location
* ``coverage_by_year.csv``             - coverage by year/location/dataset
* ``coverage_by_variable.csv``         - non-null coverage + units per variable
* ``daily_completeness_by_location.csv``
* ``daily_completeness_by_day.csv``

The validation never modifies the processed datasets.
"""

from __future__ import annotations

import logging
from datetime import date
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from src.config import (
    COVERAGE_BY_LOCATION_CSV,
    COVERAGE_BY_VARIABLE_CSV,
    COVERAGE_BY_YEAR_CSV,
    DAILY_COMPLETENESS_BY_DAY_CSV,
    DAILY_COMPLETENESS_CSV,
    DAILY_FEATURES_CSV,
    DATA_QUALITY_SUMMARY_MD,
    DEFAULT_MERGE_TOLERANCE,
    LOCAL_TIMEZONE,
    MERGE_SUMMARY_JSON,
    MERGED_HOURLY_CSV,
    MISSING_VALUES_CSV,
    NOAA_EXCLUSIONS_CSV,
    NOAA_STATION_ID,
    NOAA_SUMMARY_JSON,
    PARQUET_VERIFICATION_MD,
    PM25_EXPECTED_UNITS,
    PM25_EXTRACTION_SUMMARY_JSON,
    PM25_FLAGGED_CSV,
    PM25_HOURLY_CSV,
    QUALITY_REPORT_DIR,
    SPARK_COMPARISON_MD,
    SPARK_DAILY_PARQUET,
    VALIDATION_RESULTS_JSON,
    WEATHER_HOURLY_CSV,
    WEATHER_VARIABLES,
)
from src.features.daily_features import expected_hours_for_local_date
from src.logging_config import configure_logging
from src.storage import write_csv
from src.utils import read_json, write_json

logger = logging.getLogger(__name__)

WEATHER_UNITS = {v.output_column: v.unit for v in WEATHER_VARIABLES}
WEATHER_UNITS.update(
    {
        "datetime_utc": "UTC timestamp",
        "wind_direction_status": "category",
        "wind_measurement_code": "GHCNh Table 2 code",
        "station_id": "identifier",
        "station_name": "name",
    }
)

PM25_UNITS = {
    "location_id": "OpenAQ location id",
    "location": "name",
    "datetime": "UTC timestamp",
    "lat": "degrees north",
    "lon": "degrees east",
    "pm25": PM25_EXPECTED_UNITS,
    "pm25_units": "unit label",
}

MERGED_UNITS = {
    **PM25_UNITS,
    "weather_datetime_utc": "UTC timestamp",
    "weather_offset_minutes": "minutes",
    **WEATHER_UNITS,
}

DAILY_UNITS = {
    "location_id": "OpenAQ location id",
    "location": "name",
    "date": "America/Denver local calendar date",
    "pm25_mean": PM25_EXPECTED_UNITS,
    "pm25_max": PM25_EXPECTED_UNITS,
    "pm25_min": PM25_EXPECTED_UNITS,
    "pm25_std": PM25_EXPECTED_UNITS,
    "pm25_readings": "count",
    "pm25_coverage_fraction": "fraction of local hours with a reading (0-1)",
    "temperature_mean": "degC",
    "temperature_readings": "count",
    "dew_point_mean": "degC",
    "dew_point_readings": "count",
    "station_pressure_mean": "hPa",
    "station_pressure_readings": "count",
    "sea_level_pressure_mean": "hPa",
    "sea_level_pressure_readings": "count",
    "wind_speed_mean": "m/s",
    "wind_speed_readings": "count",
    "wind_direction_mean_deg": "degrees (circular mean)",
    "wind_direction_readings": "count",
}

WEATHER_MEASUREMENT_COLUMNS = [
    "temperature_c",
    "dew_point_c",
    "station_pressure_hpa",
    "sea_level_pressure_hpa",
    "altimeter_hpa",
    "wind_speed_ms",
    "wind_direction_deg",
]


# ---------------------------------------------------------------------------
# Loading helpers
# ---------------------------------------------------------------------------
def _parse_utc(series: pd.Series) -> pd.Series:
    return pd.to_datetime(series, utc=True, errors="coerce")


def load_processed_inputs() -> dict[str, pd.DataFrame]:
    """Load the processed datasets needed for validation."""
    pm25 = pd.read_csv(PM25_HOURLY_CSV)
    pm25["datetime"] = _parse_utc(pm25["datetime"])

    weather = pd.read_csv(WEATHER_HOURLY_CSV)
    weather["datetime_utc"] = _parse_utc(weather["datetime_utc"])

    merged = pd.read_csv(MERGED_HOURLY_CSV)
    for col in ("datetime", "weather_datetime_utc"):
        merged[col] = _parse_utc(merged[col])

    daily = pd.read_csv(DAILY_FEATURES_CSV)
    daily["date"] = pd.to_datetime(daily["date"], errors="coerce").dt.date

    return {
        "pm25_hourly": pm25,
        "weather_historical": weather,
        "merged_hourly": merged,
        "daily_features": daily,
    }


def dataset_dates(df: pd.DataFrame) -> tuple[str | None, str | None]:
    """Return first/last timestamps or dates for a dataset."""
    if "datetime" in df.columns and df["datetime"].notna().any():
        return df["datetime"].min().isoformat(), df["datetime"].max().isoformat()
    if "datetime_utc" in df.columns and df["datetime_utc"].notna().any():
        return df["datetime_utc"].min().isoformat(), df["datetime_utc"].max().isoformat()
    if "date" in df.columns and df["date"].notna().any():
        return str(df["date"].min()), str(df["date"].max())
    return None, None


# ---------------------------------------------------------------------------
# Tables
# ---------------------------------------------------------------------------
def build_missing_values_table(datasets: dict[str, pd.DataFrame]) -> pd.DataFrame:
    rows = []
    for name, df in datasets.items():
        total = len(df)
        for column in df.columns:
            missing = int(df[column].isna().sum())
            rows.append(
                {
                    "dataset": name,
                    "column": column,
                    "rows": total,
                    "missing_count": missing,
                    "missing_percent": round(100.0 * missing / total, 4) if total else 0.0,
                }
            )
    return pd.DataFrame(rows)


def build_coverage_by_variable_table(datasets: dict[str, pd.DataFrame]) -> pd.DataFrame:
    units_maps = {
        "pm25_hourly": PM25_UNITS,
        "weather_historical": WEATHER_UNITS,
        "merged_hourly": MERGED_UNITS,
        "daily_features": DAILY_UNITS,
    }
    rows = []
    for name, df in datasets.items():
        total = len(df)
        units_map = units_maps[name]
        for column in df.columns:
            series = df[column]
            non_null = int(series.notna().sum())
            numeric = pd.to_numeric(series, errors="coerce")
            has_numeric = bool(numeric.notna().any()) and not (
                pd.api.types.is_datetime64_any_dtype(series) or series.dtype == object
            )
            rows.append(
                {
                    "dataset": name,
                    "variable": column,
                    "expected_unit": units_map.get(column, ""),
                    "rows": total,
                    "non_null_count": non_null,
                    "missing_count": int(total - non_null),
                    "non_null_percent": round(100.0 * non_null / total, 4) if total else 0.0,
                    "min": float(numeric.min()) if has_numeric and numeric.notna().any() else None,
                    "max": float(numeric.max()) if has_numeric and numeric.notna().any() else None,
                }
            )
    return pd.DataFrame(rows)


def _expected_hours_for_year(year: int) -> int:
    return 366 * 24 if pd.Timestamp(year=year, month=1, day=1).is_leap_year else 365 * 24


def _expected_days_for_year(year: int) -> int:
    return 366 if pd.Timestamp(year=year, month=1, day=1).is_leap_year else 365


def _hourly_coverage_for_group(
    group: pd.DataFrame,
    datetime_column: str,
) -> dict[str, Any]:
    """Coverage stats for one location's hourly-ish observations (local dates)."""
    local = group[datetime_column].dt.tz_convert(LOCAL_TIMEZONE)
    local_dates = local.dt.date
    first_date = local_dates.min()
    last_date = local_dates.max()
    span = [ts.date() for ts in pd.date_range(first_date, last_date, freq="D")] if pd.notna(first_date) else []
    expected_by_date = {d: expected_hours_for_local_date(d) for d in span}
    expected_hours = float(sum(expected_by_date.values()))
    expected_days = len(span)

    slot_utc = group[datetime_column].dt.floor("h").astype("int64")
    slots_by_date = pd.DataFrame({"date": local_dates.to_numpy(), "slot": slot_utc.to_numpy()}).groupby("date")["slot"].nunique()
    full_days = int(
        sum(
            1
            for d, slots in slots_by_date.items()
            if slots >= expected_by_date.get(d, 24)
        )
    )
    daily_fractions = [min(1.0, slots / expected_by_date.get(d, 24)) for d, slots in slots_by_date.items()]
    ge_75 = int(sum(1 for f in daily_fractions if f >= 0.75))
    lt_50 = int(sum(1 for f in daily_fractions if f < 0.50))
    distinct_slots = int(slot_utc.nunique())

    return {
        "records": int(len(group)),
        "first_local_date": first_date,
        "last_local_date": last_date,
        "days_in_span": int(expected_days),
        "days_with_data": int(local_dates.nunique()),
        "missing_dates_in_span": int(expected_days - local_dates.nunique()),
        "expected_hour_slots": expected_hours,
        "distinct_hour_slots": distinct_slots,
        "slot_coverage_percent": round(100.0 * distinct_slots / expected_hours, 2) if expected_hours else None,
        "full_coverage_days": full_days,
        "days_coverage_ge_75": ge_75,
        "days_below_50_percent": lt_50,
        "mean_daily_coverage_fraction": round(float(np.mean(daily_fractions)), 4) if daily_fractions else None,
    }


def build_coverage_by_location_table(
    pm25: pd.DataFrame,
    merged: pd.DataFrame,
    daily: pd.DataFrame,
) -> pd.DataFrame:
    rows: list[dict[str, Any]] = []
    for dataset_name, frame, datetime_column in (
        ("pm25_hourly", pm25, "datetime"),
        ("merged_hourly", merged, "datetime"),
    ):
        for (location_id, location), group in frame.groupby(["location_id", "location"], sort=True):
            stats = _hourly_coverage_for_group(group, datetime_column)
            rows.append(
                {
                    "dataset": dataset_name,
                    "location_id": int(location_id),
                    "location": location,
                    **stats,
                }
            )

    for (location_id, location), group in daily.groupby(["location_id", "location"], sort=True):
        dates = group["date"]
        first_date = dates.min()
        last_date = dates.max()
        span = [ts.date() for ts in pd.date_range(first_date, last_date, freq="D")] if pd.notna(first_date) else []
        expected_by_date = {d: expected_hours_for_local_date(d) for d in span}
        expected_days = len(span)
        expected_hours = float(sum(expected_by_date.values()))
        coverage = group["pm25_coverage_fraction"].astype(float)
        distinct_slots = int(round(float(sum(coverage.fillna(0.0) * group["date"].map(lambda d: expected_by_date.get(d, 24))))))
        rows.append(
            {
                "dataset": "daily_features",
                "location_id": int(location_id),
                "location": location,
                "records": int(len(group)),
                "first_local_date": first_date,
                "last_local_date": last_date,
                "days_in_span": int(expected_days),
                "days_with_data": int(len(group)),
                "missing_dates_in_span": int(expected_days - len(group)),
                "expected_hour_slots": expected_hours,
                "distinct_hour_slots": distinct_slots,
                "slot_coverage_percent": round(100.0 * distinct_slots / expected_hours, 2) if expected_hours else None,
                "full_coverage_days": int((coverage >= 1.0 - 1e-9).sum()),
                "days_coverage_ge_75": int((coverage >= 0.75).sum()),
                "days_below_50_percent": int((coverage < 0.50).sum()),
                "mean_daily_coverage_fraction": round(float(coverage.mean()), 4) if len(coverage) else None,
            }
        )
    return pd.DataFrame(rows)


def build_coverage_by_year_table(
    pm25: pd.DataFrame,
    weather: pd.DataFrame,
    merged: pd.DataFrame,
    daily: pd.DataFrame,
) -> pd.DataFrame:
    rows: list[dict[str, Any]] = []

    for dataset_name, frame, datetime_column in (
        ("pm25_hourly", pm25, "datetime"),
        ("merged_hourly", merged, "datetime"),
    ):
        local = frame[datetime_column].dt.tz_convert(LOCAL_TIMEZONE)
        work = pd.DataFrame(
            {
                "location_id": frame["location_id"].astype(int).to_numpy(),
                "location": frame["location"].astype(str).to_numpy(),
                "year": local.dt.year.to_numpy(),
                "local_date": local.dt.date.to_numpy(),
                "slot": frame[datetime_column].dt.floor("h").astype("int64").to_numpy(),
            }
        )
        for (location_id, location, year), group in work.groupby(
            ["location_id", "location", "year"], sort=True
        ):
            year = int(year)
            expected_days = _expected_days_for_year(year)
            expected_hours = _expected_hours_for_year(year)
            days = int(group["local_date"].nunique())
            slots = int(group["slot"].nunique())
            rows.append(
                {
                    "dataset": dataset_name,
                    "location_id": int(location_id),
                    "location": location,
                    "year": year,
                    "year_basis": "America/Denver local year",
                    "records": int(len(group)),
                    "distinct_dates": days,
                    "distinct_hour_slots": slots,
                    "expected_days": expected_days,
                    "expected_hours": expected_hours,
                    "day_coverage_percent": round(100.0 * days / expected_days, 2),
                    "hour_coverage_percent": round(100.0 * slots / expected_hours, 2),
                }
            )

    # Weather: UTC year, one shared station.
    weather_work = pd.DataFrame(
        {
            "year": weather["datetime_utc"].dt.year.to_numpy(),
            "utc_date": weather["datetime_utc"].dt.date.to_numpy(),
            "slot": weather["datetime_utc"].dt.floor("h").astype("int64").to_numpy(),
        }
    )
    for year, group in weather_work.groupby("year", sort=True):
        year = int(year)
        expected_days = _expected_days_for_year(year)
        expected_hours = _expected_hours_for_year(year)
        days = int(group["utc_date"].nunique())
        slots = int(group["slot"].nunique())
        rows.append(
            {
                "dataset": "weather_historical",
                "location_id": None,
                "location": NOAA_STATION_ID,
                "year": year,
                "year_basis": "UTC year",
                "records": int(len(group)),
                "distinct_dates": days,
                "distinct_hour_slots": slots,
                "expected_days": expected_days,
                "expected_hours": expected_hours,
                "day_coverage_percent": round(100.0 * days / expected_days, 2),
                "hour_coverage_percent": round(100.0 * slots / expected_hours, 2),
            }
        )

    for (location_id, location, year), group in daily.groupby(
        ["location_id", "location", daily["date"].map(lambda d: d.year if pd.notna(d) else -1)],
        sort=True,
    ):
        year = int(year)
        expected_days = _expected_days_for_year(year)
        expected_hours = _expected_hours_for_year(year)
        rows.append(
            {
                "dataset": "daily_features",
                "location_id": int(location_id),
                "location": location,
                "year": year,
                "year_basis": "America/Denver local year",
                "records": int(len(group)),
                "distinct_dates": int(group["date"].nunique()),
                "distinct_hour_slots": None,
                "expected_days": expected_days,
                "expected_hours": expected_hours,
                "day_coverage_percent": round(100.0 * len(group) / expected_days, 2),
                "hour_coverage_percent": None,
            }
        )

    table = pd.DataFrame(rows)
    return table.sort_values(["dataset", "location_id", "year"], na_position="first").reset_index(drop=True)


def build_daily_completeness_tables(
    daily: pd.DataFrame,
    merged: pd.DataFrame,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Return (by_location_summary, by_day_detail) daily completeness tables."""
    by_day = daily.copy()
    by_day["expected_hours"] = by_day["date"].map(lambda d: expected_hours_for_local_date(d, LOCAL_TIMEZONE))
    by_day["pm25_full_coverage"] = by_day["pm25_coverage_fraction"].astype(float) >= 1.0 - 1e-9
    weather_reading_columns = [
        "temperature_readings",
        "dew_point_readings",
        "station_pressure_readings",
        "sea_level_pressure_readings",
        "wind_speed_readings",
        "wind_direction_readings",
    ]
    by_day["any_weather_variable_missing"] = (by_day[weather_reading_columns] == 0).any(axis=1)
    by_day = by_day[
        [
            "location_id",
            "location",
            "date",
            "expected_hours",
            "pm25_readings",
            "pm25_coverage_fraction",
            "pm25_full_coverage",
            "temperature_readings",
            "dew_point_readings",
            "station_pressure_readings",
            "sea_level_pressure_readings",
            "wind_speed_readings",
            "wind_direction_readings",
            "any_weather_variable_missing",
        ]
    ].sort_values(["location_id", "date"], kind="mergesort").reset_index(drop=True)

    rows = []
    for (location_id, location), group in by_day.groupby(["location_id", "location"], sort=True):
        first_date = group["date"].min()
        last_date = group["date"].max()
        span = [ts.date() for ts in pd.date_range(first_date, last_date, freq="D")]
        coverage = group["pm25_coverage_fraction"].astype(float)
        rows.append(
            {
                "location_id": int(location_id),
                "location": location,
                "daily_records": int(len(group)),
                "first_date": first_date,
                "last_date": last_date,
                "expected_days_in_span": len(span),
                "missing_dates_in_span": int(len(span) - len(group)),
                "total_pm25_readings": int(group["pm25_readings"].sum()),
                "full_pm25_coverage_days": int(group["pm25_full_coverage"].sum()),
                "days_coverage_ge_75": int((coverage >= 0.75).sum()),
                "days_coverage_lt_50": int((coverage < 0.50).sum()),
                "mean_pm25_coverage_fraction": round(float(coverage.mean()), 4) if len(coverage) else None,
                "median_pm25_coverage_fraction": round(float(coverage.median()), 4) if len(coverage) else None,
                "days_with_any_weather_variable_missing": int(group["any_weather_variable_missing"].sum()),
                "days_with_zero_wind_direction": int((group["wind_direction_readings"] == 0).sum()),
            }
        )
    by_location = pd.DataFrame(rows)
    return by_location, by_day


# ---------------------------------------------------------------------------
# Markdown helpers
# ---------------------------------------------------------------------------
def _fmt(value: Any, digits: int = 2) -> str:
    if value is None or value is pd.NA:
        return "n/a"
    if isinstance(value, (float, np.floating)):
        if not np.isfinite(float(value)):
            return "n/a"
        return f"{float(value):.{digits}f}"
    return str(value)


def dataframe_to_markdown(
    df: pd.DataFrame,
    columns: list[str] | None = None,
    float_digits: int = 2,
) -> str:
    if columns:
        df = df[columns]
    headers = [str(c) for c in df.columns]
    lines = ["| " + " | ".join(headers) + " |", "|" + "|".join(["---"] * len(headers)) + "|"]
    for _, row in df.iterrows():
        values = []
        for column in df.columns:
            value = row[column]
            if isinstance(value, (float, np.floating)):
                values.append(_fmt(float(value), float_digits))
            elif value is None or value is pd.NA or (isinstance(value, float) and np.isnan(value)):
                values.append("n/a")
            else:
                values.append(str(value))
        lines.append("| " + " | ".join(values) + " |")
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# Main validation
# ---------------------------------------------------------------------------
def run_validation(
    datasets: dict[str, pd.DataFrame] | None = None,
    write_reports: bool = True,
) -> dict[str, Any]:
    """Run all data-quality checks and write reports to data/quality_reports/."""
    if datasets is None:
        datasets = load_processed_inputs()

    pm25 = datasets["pm25_hourly"]
    weather = datasets["weather_historical"]
    merged = datasets["merged_hourly"]
    daily = datasets["daily_features"]

    checks: list[dict[str, Any]] = []

    def add_check(check: str, status: str, details: str) -> None:
        checks.append({"check": check, "status": status, "details": details})

    # ---- Missing values table ----
    missing_table = build_missing_values_table(datasets)

    # ---- Coverage tables ----
    coverage_location = build_coverage_by_location_table(pm25, merged, daily)
    coverage_year = build_coverage_by_year_table(pm25, weather, merged, daily)
    coverage_variable = build_coverage_by_variable_table(datasets)
    daily_completeness_location, daily_completeness_day = build_daily_completeness_tables(daily, merged)

    # ---- Duplicates ----
    pm25_duplicates = int(pm25.duplicated(subset=["location_id", "datetime"]).sum())
    add_check(
        "PM2.5 duplicate (location_id, datetime) records",
        "PASS" if pm25_duplicates == 0 else "FAIL",
        f"{pm25_duplicates} duplicates in {len(pm25):,} PM2.5 records",
    )

    weather_duplicates = int(weather.duplicated(subset=["datetime_utc"]).sum())
    add_check(
        "Weather duplicate timestamps",
        "PASS" if weather_duplicates == 0 else "FAIL",
        f"{weather_duplicates} duplicate timestamps in {len(weather):,} weather observations",
    )

    merged_duplicates = int(merged.duplicated(subset=["location_id", "datetime"]).sum())
    add_check(
        "Merged duplicate (location_id, datetime) records",
        "PASS" if merged_duplicates == 0 else "FAIL",
        f"{merged_duplicates} duplicates in {len(merged):,} merged rows",
    )

    daily_duplicates = int(daily.duplicated(subset=["location_id", "date"]).sum())
    add_check(
        "Daily duplicate (location_id, date) records",
        "PASS" if daily_duplicates == 0 else "FAIL",
        f"{daily_duplicates} duplicates in {len(daily):,} daily rows",
    )

    # ---- Invalid timestamps ----
    merge_key_consistency = bool(
        merged["weather_datetime_utc"].notna().eq(merged["weather_offset_minutes"].notna()).all()
    )
    invalid_time_counts = {
        "pm25": int(pm25["datetime"].isna().sum()),
        "weather": int(weather["datetime_utc"].isna().sum()),
        "merged_datetime": int(merged["datetime"].isna().sum()),
        "merged_weather_key_offset_mismatch": 0 if merge_key_consistency else 1,
        "daily_date": int(pd.Series(daily["date"]).isna().sum()),
    }
    add_check(
        "Invalid timestamps / dates",
        "PASS" if all(v == 0 for v in invalid_time_counts.values()) else "FAIL",
        ", ".join(f"{k}={v}" for k, v in invalid_time_counts.items()),
    )

    # ---- PM2.5 values and units ----
    pm25_min = float(min(pm25["pm25"].min(), merged["pm25"].min(), daily["pm25_min"].min(), daily["pm25_mean"].min()))
    negative_counts = {
        "pm25_hourly": int((pm25["pm25"] < 0).sum()),
        "merged_hourly": int((merged["pm25"] < 0).sum()),
        "daily_min": int((daily["pm25_min"] < 0).sum()),
    }
    add_check(
        "Negative PM2.5 measurements",
        "PASS" if sum(negative_counts.values()) == 0 else "FAIL",
        f"minimum={pm25_min:.3f} ug/m3; negatives={negative_counts}",
    )

    units_pm25 = sorted(pm25["pm25_units"].astype(str).unique().tolist())
    add_check(
        "Unexpected PM2.5 units",
        "PASS" if units_pm25 == [PM25_EXPECTED_UNITS] else "FAIL",
        f"units in PM2.5 dataset: {units_pm25}; expected ['{PM25_EXPECTED_UNITS}']",
    )

    # ---- Wind direction validity ----
    dir_out_of_range = int(
        (
            weather["wind_direction_deg"].dropna().lt(0)
            | weather["wind_direction_deg"].dropna().gt(360)
            | weather["wind_direction_deg"].dropna().eq(999)
        ).sum()
    )
    merged_dir_bad = int(
        (
            merged["wind_direction_deg"].dropna().lt(0)
            | merged["wind_direction_deg"].dropna().gt(360)
            | merged["wind_direction_deg"].dropna().eq(999)
        ).sum()
    )
    status_consistency = bool(
        (
            weather["wind_direction_deg"].notna()
            == weather["wind_direction_status"].eq("valid")
        ).all()
    )
    wind_status_counts = {
        str(k): int(v) for k, v in weather["wind_direction_status"].value_counts().items()
    }
    add_check(
        "Invalid wind directions (999 or outside 0-360)",
        "PASS" if dir_out_of_range == 0 and merged_dir_bad == 0 and status_consistency else "FAIL",
        f"weather_out_of_range={dir_out_of_range}, merged_out_of_range={merged_dir_bad}, "
        f"status_consistent={status_consistency}, status_counts={wind_status_counts}",
    )

    # ---- Weather physical range checks ----
    range_violations = {}
    for variable in WEATHER_VARIABLES:
        col = variable.output_column
        allowed = weather[col].between(variable.physical_min, variable.physical_max)
        violations = int((weather[col].notna() & ~allowed).sum())
        range_violations[col] = violations
    total_range_violations = sum(range_violations.values())
    add_check(
        "Invalid weather values (outside physical range)",
        "PASS" if total_range_violations == 0 else "FAIL",
        f"out_of_range={range_violations}",
    )

    both = weather[["temperature_c", "dew_point_c"]].dropna()
    dew_gt_temp = int((both["dew_point_c"] > both["temperature_c"] + 0.5).sum())
    add_check(
        "Dew point exceeds air temperature (> 0.5 C)",
        "PASS" if dew_gt_temp == 0 else "WARN",
        f"{dew_gt_temp} rows among {len(both):,} with both values",
    )

    # ---- Merge / unmatched checks ----
    unmatched_mask = merged["weather_datetime_utc"].isna()
    unmatched_count = int(unmatched_mask.sum())
    unmatched_percent = 100.0 * unmatched_count / len(merged) if len(merged) else 0.0
    tolerance_source = DEFAULT_MERGE_TOLERANCE
    merge_summary = None
    if MERGE_SUMMARY_JSON.exists():
        merge_summary = read_json(MERGE_SUMMARY_JSON)
        tolerance_source = merge_summary.get("method", {}).get("tolerance", DEFAULT_MERGE_TOLERANCE)
    tolerance = pd.Timedelta(tolerance_source)
    matched_offsets = merged.loc[~unmatched_mask, "weather_offset_minutes"].dropna().abs()
    max_abs_offset = float(matched_offsets.max()) if len(matched_offsets) else 0.0
    offsets_within_tolerance = bool((matched_offsets <= tolerance.total_seconds() / 60.0 + 1e-9).all())
    add_check(
        "Unmatched PM2.5/weather observations",
        "PASS" if unmatched_percent <= 1.0 else "WARN",
        f"{unmatched_count:,} of {len(merged):,} rows ({unmatched_percent:.3f}%) have no weather observation "
        f"within tolerance; see unmatched_pm25_observations.csv",
    )
    add_check(
        "Matching tolerance respected",
        "PASS" if offsets_within_tolerance else "FAIL",
        f"tolerance={tolerance}, max absolute offset={max_abs_offset:.1f} minutes, "
        f"offset>0 means weather earlier",
    )

    missing_dates_total = int(coverage_location["missing_dates_in_span"].sum())
    add_check(
        "Missing local dates inside each location's observation span",
        "WARN" if missing_dates_total > 0 else "PASS",
        f"{missing_dates_total:,} missing location-dates across hourly/daily tables; "
        f"PM2.5 coverage is sparse in places and must not be described as complete hourly coverage",
    )
    min_pm25_coverage = float(coverage_location.loc[coverage_location["dataset"] == "pm25_hourly", "slot_coverage_percent"].min())
    add_check(
        "PM2.5 observation coverage by location",
        "WARN" if min_pm25_coverage < 100.0 else "PASS",
        "; ".join(
            f"{row['location']}: {row['records']:,} records, {row['slot_coverage_percent']:.1f}% of local hour slots, "
            f"{row['days_with_data']}/{row['days_in_span']} days with data"
            for _, row in coverage_location[coverage_location["dataset"] == "pm25_hourly"].iterrows()
        ),
    )

    # ---- Daily aggregation completeness checks ----
    merged_local = merged.copy()
    merged_local["local_date"] = merged_local["datetime"].dt.tz_convert(LOCAL_TIMEZONE).dt.date
    expected_groups = int(merged_local.groupby(["location_id", "local_date"]).ngroups)
    daily_rows = len(daily)
    total_readings = int(daily["pm25_readings"].sum())
    empty_groups = int((daily["pm25_readings"] <= 0).sum())
    ordering_violations = int(
        (
            (daily["pm25_min"] > daily["pm25_mean"] + 1e-9)
            | (daily["pm25_mean"] > daily["pm25_max"] + 1e-9)
        ).sum()
    )
    weather_reading_columns = [
        "temperature_readings",
        "dew_point_readings",
        "station_pressure_readings",
        "sea_level_pressure_readings",
        "wind_speed_readings",
        "wind_direction_readings",
    ]
    weather_readings_exceed_pm25 = int(
        (daily[weather_reading_columns].gt(daily["pm25_readings"], axis=0)).any(axis=1).sum()
    )
    coverage_out_of_bounds = int(
        ((daily["pm25_coverage_fraction"] < 0) | (daily["pm25_coverage_fraction"] > 1)).sum()
    )
    daily_consistent = (
        daily_rows == expected_groups
        and total_readings == len(merged)
        and empty_groups == 0
        and ordering_violations == 0
        and weather_readings_exceed_pm25 == 0
        and coverage_out_of_bounds == 0
    )
    add_check(
        "Daily aggregation completeness consistency",
        "PASS" if daily_consistent else "FAIL",
        f"daily_rows={daily_rows} vs unique(location, local_date) groups={expected_groups}; "
        f"sum(pm25_readings)={total_readings} vs merged rows={len(merged)}; empty_groups={empty_groups}; "
        f"min<=mean<=max violations={ordering_violations}; weather_readings>pm25_readings rows={weather_readings_exceed_pm25}; "
        f"coverage out of [0,1]={coverage_out_of_bounds}",
    )
    days_below_75 = int((daily["pm25_coverage_fraction"] < 0.75).sum())
    full_days = int((daily["pm25_coverage_fraction"] >= 1.0 - 1e-9).sum())
    add_check(
        "Daily PM2.5 temporal completeness",
        "WARN" if days_below_75 > 0 else "PASS",
        f"{full_days:,} of {daily_rows:,} location-days have a reading in every local hour; "
        f"{days_below_75:,} location-days have < 75% local-hour coverage; "
        f"daily rows preserve the reading counts via pm25_readings and pm25_coverage_fraction",
    )

    # ---- Spark output validation (if present) ----
    spark_info: dict[str, Any] = {"available": False}
    if SPARK_DAILY_PARQUET.exists():
        spark_df = pd.read_parquet(SPARK_DAILY_PARQUET)
        spark_df["date"] = pd.to_datetime(spark_df["date"], errors="coerce").dt.date
        spark_info = {
            "available": True,
            "rows": int(len(spark_df)),
            "columns": list(spark_df.columns),
        }
        key_match = set(
            zip(spark_df["location_id"].astype(int), spark_df["date"].astype(str))
        ) == set(zip(daily["location_id"].astype(int), daily["date"].astype(str)))
        spark_ok = len(spark_df) == daily_rows and key_match and SPARK_COMPARISON_MD.exists()
        add_check(
            "PySpark daily output validation",
            "PASS" if spark_ok else "WARN",
            f"rows={len(spark_df)} vs pandas daily rows={daily_rows}; key_sets_match={key_match}; "
            f"comparison_report_exists={SPARK_COMPARISON_MD.exists()}",
        )
    else:
        add_check(
            "PySpark daily output validation",
            "WARN",
            "Spark output not found (run src.processing.spark_historical_etl first)",
        )

    # ---- Parquet equivalence report presence ----
    if PARQUET_VERIFICATION_MD.exists():
        add_check(
            "CSV/Parquet verification report",
            "PASS",
            "data/quality_reports/parquet_verification.md exists",
        )
    else:
        add_check(
            "CSV/Parquet verification report",
            "WARN",
            "parquet_verification.md not found (run src.processing.verify_parquet_outputs)",
        )

    # ---- PM2.5 screening flags ----
    screening_summary: dict[str, Any] | None = None
    if PM25_FLAGGED_CSV.exists():
        flagged = pd.read_csv(PM25_FLAGGED_CSV)
        screening_summary = {
            "total": int(len(flagged)),
            "counts": {str(k): int(v) for k, v in flagged["quality_flag"].value_counts().items()},
            "by_location": {
                str(loc): {str(k): int(v) for k, v in grp["quality_flag"].value_counts().items()}
                for loc, grp in flagged.groupby("location")
            },
        }
        add_check(
            "PM2.5 screening flags available",
            "PASS" if len(flagged) == len(pm25) else "WARN",
            f"flagged rows={len(flagged)} vs pm25 rows={len(pm25)}; categories={screening_summary['counts']}",
        )

    # ---- Exclusion / raw processing summaries ----
    noaa_summary = read_json(NOAA_SUMMARY_JSON) if NOAA_SUMMARY_JSON.exists() else None
    pm25_summary = read_json(PM25_EXTRACTION_SUMMARY_JSON) if PM25_EXTRACTION_SUMMARY_JSON.exists() else None

    overall_status = "FAIL" if any(c["status"] == "FAIL" for c in checks) else (
        "WARN" if any(c["status"] == "WARN" for c in checks) else "PASS"
    )

    result: dict[str, Any] = {
        "overall_status": overall_status,
        "checks": checks,
        "datasets": {
            name: {
                "rows": int(len(df)),
                "columns": int(len(df.columns)),
                "first": dataset_dates(df)[0],
                "last": dataset_dates(df)[1],
            }
            for name, df in datasets.items()
        },
        "pm25_screening": screening_summary,
        "spark": spark_info,
        "unmatched": {
            "count": unmatched_count,
            "percent": round(unmatched_percent, 4),
            "by_location": {
                str(k): int(v) for k, v in merged.loc[unmatched_mask, "location"].value_counts().items()
            },
        },
        "merge_tolerance": str(tolerance),
        "noaa_processing_summary_available": noaa_summary is not None,
        "pm25_extraction_summary_available": pm25_summary is not None,
    }

    if write_reports:
        QUALITY_REPORT_DIR.mkdir(parents=True, exist_ok=True)
        write_csv(missing_table, MISSING_VALUES_CSV)
        write_csv(coverage_location, COVERAGE_BY_LOCATION_CSV)
        write_csv(coverage_year, COVERAGE_BY_YEAR_CSV)
        write_csv(coverage_variable, COVERAGE_BY_VARIABLE_CSV)
        write_csv(daily_completeness_location, DAILY_COMPLETENESS_CSV)
        write_csv(
            daily_completeness_day.assign(date=daily_completeness_day["date"].astype(str)),
            DAILY_COMPLETENESS_BY_DAY_CSV,
        )
        write_json(result, VALIDATION_RESULTS_JSON)
        report = render_validation_report(
            result=result,
            datasets=datasets,
            missing_table=missing_table,
            coverage_location=coverage_location,
            coverage_year=coverage_year,
            coverage_variable=coverage_variable,
            daily_completeness_location=daily_completeness_location,
            daily_completeness_day=daily_completeness_day,
            noaa_summary=noaa_summary,
            pm25_summary=pm25_summary,
            merge_summary=merge_summary,
        )
        DATA_QUALITY_SUMMARY_MD.write_text(report, encoding="utf-8")
        logger.info("Wrote data quality summary: %s", DATA_QUALITY_SUMMARY_MD)
        logger.info("Validation overall status: %s", overall_status)
    return result


# ---------------------------------------------------------------------------
# Report rendering
# ---------------------------------------------------------------------------
def render_validation_report(
    result: dict[str, Any],
    datasets: dict[str, pd.DataFrame],
    missing_table: pd.DataFrame,
    coverage_location: pd.DataFrame,
    coverage_year: pd.DataFrame,
    coverage_variable: pd.DataFrame,
    daily_completeness_location: pd.DataFrame,
    daily_completeness_day: pd.DataFrame,
    noaa_summary: dict[str, Any] | None,
    pm25_summary: dict[str, Any] | None,
    merge_summary: dict[str, Any] | None,
) -> str:
    pm25 = datasets["pm25_hourly"]
    weather = datasets["weather_historical"]
    merged = datasets["merged_hourly"]
    daily = datasets["daily_features"]
    lines: list[str] = []
    lines.append("# Week 2 Data Quality Report")
    lines.append("")
    lines.append(f"**Overall validation status: `{result['overall_status']}`**")
    lines.append("")
    lines.append(
        "This report is generated automatically by `src/processing/validate_data.py`. "
        "Validation does not modify any dataset. Missing weather values, sparse PM2.5 "
        "coverage and DST-related partial days are expected characteristics of the source "
        "data and are reported as warnings rather than hidden."
    )
    lines.append("")

    # 1. Dataset counts & date ranges
    lines.append("## 1. Datasets, record counts and date ranges")
    lines.append("")
    lines.append("| Dataset | Rows | Columns | First timestamp/date | Last timestamp/date |")
    lines.append("|---|---:|---:|---|---|")
    for name, info in result["datasets"].items():
        lines.append(
            f"| `{name}` | {info['rows']:,} | {info['columns']} | {info['first']} | {info['last']} |"
        )
    lines.append("")
    spark = result.get("spark", {})
    if spark.get("available"):
        lines.append(f"- PySpark daily output: {spark['rows']:,} rows, {len(spark['columns'])} columns.")
    else:
        lines.append("- PySpark daily output: not available when this report was generated.")
    lines.append("")

    # 2. Processing and exclusions
    lines.append("## 2. Records processed and records excluded")
    lines.append("")
    if pm25_summary is not None:
        t = pm25_summary["totals"]
        lines.append("### OpenAQ PM2.5 extraction")
        lines.append("")
        lines.append("| Item | Records |")
        lines.append("|---|---:|")
        lines.append(f"| Archive files read | {t['files_read']:,} (failed: {t['files_failed']}) |")
        lines.append(f"| Raw rows read | {t['raw_rows_read']:,} |")
        lines.append(f"| Excluded: parameter other than PM2.5 | {t['non_pm25_rows']:,} |")
        lines.append(f"| Excluded: non-target location | {t['non_target_location_rows']:,} |")
        lines.append(f"| Excluded: unexpected units | {t['unexpected_unit_rows']:,} |")
        lines.append(f"| Excluded: invalid timestamp | {t['invalid_timestamp_rows']:,} |")
        lines.append(f"| Excluded: invalid/missing value | {t['invalid_or_missing_value_rows']:,} |")
        lines.append(f"| Excluded: negative value | {t['negative_value_rows']:,} |")
        lines.append(f"| Excluded: duplicate (location_id, datetime) | {t['duplicate_location_timestamp_rows']:,} |")
        lines.append(f"| Valid PM2.5 records written | **{pm25_summary['valid_records']:,}** |")
        lines.append("")
    if noaa_summary is not None:
        t = noaa_summary["totals"]
        lines.append("### NOAA GHCNh weather processing")
        lines.append("")
        lines.append("| Item | Records |")
        lines.append("|---|---:|")
        lines.append(f"| Raw GHCNh rows read | {t['raw_rows']:,} |")
        lines.append(f"| Rows removed: invalid timestamp | {t['invalid_timestamp_rows_removed']:,} |")
        lines.append(f"| Rows removed: duplicate timestamp | {t['duplicate_timestamp_rows_removed']:,} |")
        lines.append(f"| Weather rows written | **{t['output_rows']:,}** |")
        lines.append(f"| Variable values excluded (set to missing) | {t['excluded_values_total']:,} |")
        lines.append(f"| Values retained with unverified QC | {t['retained_unverified_values_total']:,} |")
        lines.append("")
        lines.append("Exclusion reasons:")
        lines.append("")
        lines.append("| Reason | Records |")
        lines.append("|---|---:|")
        for reason, count in sorted(noaa_summary["exclusions_by_reason"].items(), key=lambda kv: -kv[1]):
            lines.append(f"| `{reason}` | {count:,} |")
        lines.append("")
        lines.append(
            "Details: `data/quality_reports/noaa_weather_quality_report.md`, "
            "`noaa_excluded_values.csv`, `noaa_qc_source_combinations.csv`."
        )
        lines.append("")
    if merge_summary is not None:
        lines.append("### PM2.5 / weather merge")
        lines.append("")
        lines.append(
            f"- PM2.5 rows in: {merge_summary['pm25_input_records']:,}; weather observations in: "
            f"{merge_summary['weather_input_records']:,}; merged rows out: {merge_summary['merged_records']:,}."
        )
        lines.append(
            f"- Matched: {merge_summary['matched_records']:,}; unmatched: {merge_summary['unmatched_records']:,} "
            f"({merge_summary['unmatched_percent']:.3f}%). Matching: {merge_summary['method']['direction']} "
            f"within {merge_summary['method']['tolerance']}."
        )
        unmatched_by_loc = ", ".join(
            f"{k}: {v}" for k, v in merge_summary.get("unmatched_by_location", {}).items()
        )
        lines.append(f"- Unmatched by location: {unmatched_by_loc}.")
        lines.append("- Details: `data/quality_reports/merge_report.md`, `unmatched_pm25_observations.csv`.")
        lines.append("")
        lines.append("Missing weather variables in the merged dataset:")
        lines.append("")
        lines.append("| Variable | Missing rows | % of all rows | Missing among matched | % of matched |")
        lines.append("|---|---:|---:|---:|---:|")
        for column, info in merge_summary["weather_missing_values"].items():
            lines.append(
                f"| `{column}` | {info['missing_count']:,} | {info['missing_percent_all_rows']:.3f} | "
                f"{info['missing_among_matched_count']:,} | {info['missing_among_matched_percent']:.3f} |"
            )
        lines.append("")
    if noaa_summary is not None:
        lines.append("### Actual NOAA observation timing (not continuously hourly)")
        lines.append("")
        lines.append(
            f"- {noaa_summary['coverage_note']}"
        )
        lines.append(
            f"- Unique weather timestamps: {noaa_summary['overall_interval_summary']['observations']:,}; "
            f"median interval {noaa_summary['overall_interval_summary']['interval_minutes']['p50']:.0f} min; "
            f"max gap {noaa_summary['overall_interval_summary']['interval_minutes']['max']:.0f} min; "
            f"gaps > 60 min: {noaa_summary['overall_interval_summary']['gaps_gt_60min']}."
        )
        lines.append("")

    # 3. Validation checks
    lines.append("## 3. Validation checks")
    lines.append("")
    lines.append("| Check | Status | Details |")
    lines.append("|---|---|---|")
    for check in result["checks"]:
        details = str(check["details"]).replace("|", "/")
        lines.append(f"| {check['check']} | {check['status']} | {details} |")
    lines.append("")

    # 4. Missing values
    lines.append("## 4. Missing values")
    lines.append("")
    lines.append(
        "Full table (every dataset/column): `data/quality_reports/missing_values.csv`. "
        "Columns with any missing values are listed below:"
    )
    lines.append("")
    missing_nonzero = missing_table[missing_table["missing_count"] > 0]
    if missing_nonzero.empty:
        lines.append("No missing values were found.")
    else:
        lines.append("| Dataset | Column | Missing | Total rows | Missing % |")
        lines.append("|---|---|---:|---:|---:|")
        for _, row in missing_nonzero.iterrows():
            lines.append(
                f"| `{row['dataset']}` | `{row['column']}` | {int(row['missing_count']):,} | "
                f"{int(row['rows']):,} | {row['missing_percent']:.3f} |"
            )
    lines.append("")

    # 5. PM2.5 screening
    screening = result.get("pm25_screening")
    if screening:
        lines.append("## 5. PM2.5 screening categories")
        lines.append("")
        lines.append(
            f"Source: `data/processed/hourly/pm25_historical_quality_flagged.csv` ({screening['total']:,} rows). "
            "These are screening categories, **not** official sensor validity certifications; high and extreme "
            "values are preserved."
        )
        lines.append("")
        lines.append("| Location | Normal (<=35) | High (>35 to <=100) | Extreme (>100) |")
        lines.append("|---|---:|---:|---:|")
        for location, counts in screening["by_location"].items():
            lines.append(
                f"| {location} | {counts.get('normal', 0):,} | {counts.get('high', 0):,} | {counts.get('extreme', 0):,} |"
            )
        lines.append("")
        lines.append(
            f"Totals: normal={screening['counts'].get('normal', 0):,}, "
            f"high={screening['counts'].get('high', 0):,}, extreme={screening['counts'].get('extreme', 0):,}."
        )
        lines.append("")

    # 6. Per-location coverage
    lines.append("## 6. Observation coverage by location")
    lines.append("")
    lines.append(
        "Coverage is expressed against local calendar hours/dates. PM2.5 records come from "
        "OpenAQ sensor archives that are sparse in places; 'slot coverage' is the percentage "
        "of local hour slots with at least one reading. This is **not** complete hourly coverage."
    )
    lines.append("")
    hourly_cov = coverage_location[coverage_location["dataset"].isin(["pm25_hourly", "merged_hourly"])]
    lines.append(
        dataframe_to_markdown(
            hourly_cov,
            columns=[
                "dataset", "location_id", "location", "records", "first_local_date", "last_local_date",
                "days_in_span", "days_with_data", "missing_dates_in_span", "expected_hour_slots",
                "distinct_hour_slots", "slot_coverage_percent", "full_coverage_days",
                "days_coverage_ge_75", "days_below_50_percent", "mean_daily_coverage_fraction",
            ],
        )
    )
    lines.append("")
    lines.append("Weather observation coverage (shared station USW00023050, UTC):")
    lines.append("")
    if noaa_summary is not None:
        lines.append("| Year | Raw rows | Valid rows | Days with obs | Day coverage % | Distinct hours | Hour coverage % | Obs/day median | Max gap (min) |")
        lines.append("|---|---:|---:|---:|---:|---:|---:|---:|---:|")
        for f in noaa_summary["files"]:
            lines.append(
                f"| {f['year']} | {f['raw_rows']:,} | {f['valid_rows']:,} | {f['days_with_observations']} | "
                f"{f['day_coverage_percent']:.2f} | {f['distinct_hours_with_observations']:,} | "
                f"{f['hour_coverage_percent']:.2f} | {f['observations_per_day']['median']:.1f} | "
                f"{f['interval_summary']['interval_minutes']['max']:.1f} |"
            )
        lines.append("")
        lines.append(
            "The station reports multiple synoptic observations per hour (mostly at :52 and :00), "
            "so the number of observations per day is about 32 rather than 24; distinct-hour coverage "
            "does not mean an observation was recorded at every exact hour boundary."
        )
        lines.append("")

    # 7. Coverage by year
    lines.append("## 7. Coverage by year")
    lines.append("")
    lines.append("Full table: `data/quality_reports/coverage_by_year.csv`.")
    lines.append("")
    year_display = coverage_year.copy()
    year_display["location_id"] = year_display["location_id"].map(
        lambda v: "" if pd.isna(v) else str(int(v))
    )
    year_display["distinct_hour_slots"] = year_display["distinct_hour_slots"].map(
        lambda v: "" if pd.isna(v) else str(int(v))
    )
    year_display["hour_coverage_percent"] = year_display["hour_coverage_percent"].map(
        lambda v: "" if pd.isna(v) else _fmt(float(v), 2)
    )
    lines.append(
        dataframe_to_markdown(
            year_display,
            columns=[
                "dataset", "location_id", "location", "year", "year_basis", "records",
                "distinct_dates", "distinct_hour_slots", "expected_days", "expected_hours",
                "day_coverage_percent", "hour_coverage_percent",
            ],
        )
    )
    lines.append("")

    # 8. Coverage by variable (key measurement vars)
    lines.append("## 8. Coverage by variable")
    lines.append("")
    lines.append("Full table (all columns, units, min/max): `data/quality_reports/coverage_by_variable.csv`.")
    lines.append("")
    key_vars = [
        "pm25", "temperature_c", "dew_point_c", "station_pressure_hpa",
        "sea_level_pressure_hpa", "altimeter_hpa", "wind_speed_ms", "wind_direction_deg",
    ]
    cov_var_display = coverage_variable[
        (coverage_variable["dataset"].isin(["pm25_hourly", "weather_historical", "merged_hourly"]))
        & (coverage_variable["variable"].isin(key_vars))
    ]
    lines.append(
        dataframe_to_markdown(
            cov_var_display,
            columns=["dataset", "variable", "expected_unit", "rows", "non_null_count", "missing_count", "non_null_percent", "min", "max"],
        )
    )
    lines.append("")
    daily_var_display = coverage_variable[
        (coverage_variable["dataset"] == "daily_features")
        & (
            coverage_variable["variable"].str.endswith("_mean")
            | coverage_variable["variable"].str.endswith("_readings")
            | coverage_variable["variable"].isin(["pm25_std", "pm25_coverage_fraction", "wind_direction_mean_deg"])
        )
    ]
    lines.append("Daily feature coverage:")
    lines.append("")
    lines.append(
        dataframe_to_markdown(
            daily_var_display,
            columns=["variable", "expected_unit", "rows", "non_null_count", "missing_count", "non_null_percent", "min", "max"],
        )
    )
    lines.append("")

    # 9. Daily aggregation completeness
    lines.append("## 9. Daily aggregation completeness")
    lines.append("")
    lines.append("Per-location summary (`daily_completeness_by_location.csv`):")
    lines.append("")
    lines.append(dataframe_to_markdown(daily_completeness_location))
    lines.append("")
    lines.append(
        "Per-day detail (2,488 rows): `data/quality_reports/daily_completeness_by_day.csv`."
    )
    lines.append("")
    coverage_values = daily["pm25_coverage_fraction"].astype(float)
    lines.append(
        f"- Daily rows: {len(daily):,}; location-days with a reading in every local hour: "
        f"{int((coverage_values >= 1.0 - 1e-9).sum()):,}; "
        f"mean coverage: {coverage_values.mean():.3f}; median coverage: {coverage_values.median():.3f}."
    )
    lines.append(
        f"- Location-days with < 50% local-hour coverage: {int((coverage_values < 0.5).sum()):,}; "
        f"days with a single reading (`pm25_std` is NaN): {int(daily['pm25_std'].isna().sum()):,}."
    )
    lines.append(
        f"- Location-days where at least one weather variable has zero valid matched readings: "
        f"{int(daily_completeness_day['any_weather_variable_missing'].sum()):,}."
    )
    lines.append("")

    # 10. Unmatched details
    lines.append("## 10. Unmatched PM2.5 observations")
    lines.append("")
    unmatched = result["unmatched"]
    lines.append(
        f"- Total unmatched: {unmatched['count']:,} ({unmatched['percent']:.3f}% of merged rows)."
    )
    lines.append(
        f"- By location: {', '.join(f'{k}: {v}' for k, v in unmatched['by_location'].items()) or 'none'}."
    )
    if unmatched["count"]:
        lines.append(
            "- All unmatched PM2.5 rows occur after the end of the 2024 GHCNh file "
            "(2025-01-01 UTC, local 2024-12-31 evening) and have no weather observation within the "
            "configured tolerance. They are preserved with missing weather fields and listed in "
            "`data/quality_reports/unmatched_pm25_observations.csv`."
        )
    lines.append("")

    # 11. Limitations
    lines.append("## 11. Known limitations and data coverage issues")
    lines.append("")
    lines.append(
        "- **Sparse PM2.5 coverage:** the three OpenAQ locations do not cover every hour of 2022-2024; "
        "coverage differs by location and is much lower in 2022 than 2024 (see coverage-by-year table). "
        "Daily features therefore include `pm25_readings` and `pm25_coverage_fraction`."
    )
    lines.append(
        "- **Shared weather proxy:** the NOAA station is Albuquerque International Airport and is used as a "
        "nearby proxy for all three air-quality locations; weather conditions at a monitoring site may differ."
    )
    lines.append(
        "- **Not continuously hourly weather:** GHCNh observations are synoptic reports at irregular minutes; "
        "the dataset has ~32 observations/day at mostly :52 and :00, with median interval 52 min."
    )
    lines.append(
        "- **Missing weather variables:** altimeter is absent for about a third of merged rows; wind direction "
        "is missing when NOAA reports calm/variable wind (999) or when QC/values were excluded. No interpolation "
        "was applied."
    )
    lines.append(
        "- **PM2.5 screening categories** (normal/high/extreme) are descriptive thresholds, not official "
        "sensor-validity certifications. High/extreme observations are retained."
    )
    lines.append(
        "- **Partial local day on 2025-01-01:** a few UTC 2025-01-01 observations convert to local "
        "2025-01-01 (00:00 local) and form a partial day with no 2025 weather data; these rows are kept "
        "and flagged through reading counts and coverage fractions."
    )
    lines.append(
        "- **Daylight saving time:** local dates use `America/Denver`; DST transition days have 23 or 25 "
        "hours, and coverage fractions use the correct expected hour count."
    )
    lines.append(
        "- **Week 2 scope:** this is the data-engineering phase. No machine-learning model is trained or "
        "evaluated here."
    )
    lines.append("")
    lines.append("## 12. Report files")
    lines.append("")
    for name in [
        "noaa_weather_quality_report.md",
        "pm25_extraction_report.md",
        "merge_report.md",
        "parquet_verification.md",
        "spark_vs_pandas_comparison.md",
        "data_quality_summary.md",
        "missing_values.csv",
        "coverage_by_location.csv",
        "coverage_by_year.csv",
        "coverage_by_variable.csv",
        "daily_completeness_by_location.csv",
        "daily_completeness_by_day.csv",
        "noaa_excluded_values.csv",
        "noaa_qc_source_combinations.csv",
        "unmatched_pm25_observations.csv",
        "validation_results.json",
    ]:
        lines.append(f"- `data/quality_reports/{name}`")
    lines.append("")
    return "\n".join(lines)


def main() -> None:
    configure_logging()
    result = run_validation()
    logger.info(
        "Validation complete: status=%s, checks=%d",
        result["overall_status"],
        len(result["checks"]),
    )


if __name__ == "__main__":
    main()
