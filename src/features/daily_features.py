"""Historical daily feature generation (Week 2, Task C).

Converts UTC hourly PM2.5/weather observations to Albuquerque local time
(``America/Denver``), groups by location and local calendar date, and
computes daily PM2.5 and weather features including a circular mean wind
direction.  The number of valid observations used for every variable is
stored alongside the statistics.

Outputs
-------
data/processed/daily/daily_features.csv
data/processed/daily/daily_features.parquet
"""

from __future__ import annotations

import argparse
import logging
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from src.config import (
    DAILY_FEATURES_CSV,
    DAILY_FEATURES_PARQUET,
    DAILY_OUTPUT_COLUMNS,
    LOCAL_TIMEZONE,
    MERGED_HOURLY_CSV,
)
from src.logging_config import configure_logging
from src.storage import write_csv_and_parquet

logger = logging.getLogger(__name__)

PM25_COLUMN = "pm25"
WEATHER_COLUMNS = [
    "temperature_c",
    "dew_point_c",
    "station_pressure_hpa",
    "sea_level_pressure_hpa",
    "wind_speed_ms",
    "wind_direction_deg",
]


def circular_mean_degrees(values: pd.Series | np.ndarray | list[float]) -> float:
    """Circular mean of compass directions in degrees (0-360).

    Arithmetic means of bearings are wrong across north (e.g. the mean of
    350 and 10 degrees is 0, not 180).  This converts each direction to a
    unit vector, averages the vectors, and converts the resultant angle back
    to degrees in [0, 360).  Empty/all-missing input returns ``NaN``.
    """
    series = pd.Series(values, dtype="float64").dropna()
    if series.empty:
        return float("nan")

    radians = np.deg2rad(series.to_numpy(dtype="float64"))
    sin_mean = float(np.sin(radians).mean())
    cos_mean = float(np.cos(radians).mean())
    magnitude = float(np.hypot(sin_mean, cos_mean))
    if magnitude < 1e-12:
        # Directions cancel out completely; the mean direction is undefined.
        return float("nan")

    angle = float(np.rad2deg(np.arctan2(sin_mean, cos_mean)))
    angle = angle % 360.0
    # Floating-point modulo can return exactly 360.0 for tiny negative
    # angles (e.g. a single 0-degree bearing); normalise to [0, 360).
    if angle >= 360.0 - 1e-12:
        angle = 0.0
    return angle


def expected_hours_for_local_date(local_date: date, timezone: str = LOCAL_TIMEZONE) -> float:
    """Expected number of local hours in a calendar date (23/24/25 for DST)."""
    start = pd.Timestamp(local_date.year, local_date.month, local_date.day, tz=timezone)
    next_day = local_date + timedelta(days=1)
    end = pd.Timestamp(next_day.year, next_day.month, next_day.day, tz=timezone)
    return float((end - start).total_seconds() / 3600.0)


def aggregate_daily_features(
    merged: pd.DataFrame,
    timezone: str = LOCAL_TIMEZONE,
) -> pd.DataFrame:
    """Aggregate UTC merged observations into local daily features.

    ``merged`` must contain ``location_id``, ``location``, ``datetime`` (UTC),
    ``pm25`` and the weather columns.  Groups with zero valid PM2.5 readings
    are removed rather than emitting misleading empty statistics.
    """
    required = ["location_id", "location", "datetime", "pm25", *WEATHER_COLUMNS]
    missing = [c for c in required if c not in merged.columns]
    if missing:
        raise ValueError(f"Merged dataset is missing required columns: {missing}")

    work = merged.copy()
    work["datetime"] = pd.to_datetime(work["datetime"], utc=True, errors="coerce")
    invalid_timestamps = int(work["datetime"].isna().sum())
    if invalid_timestamps:
        logger.warning("Dropping %d rows with invalid timestamps before daily aggregation", invalid_timestamps)
        work = work.loc[work["datetime"].notna()].copy()

    work["location_id"] = pd.to_numeric(work["location_id"], errors="raise").astype(int)
    for column in ["pm25", *WEATHER_COLUMNS]:
        work[column] = pd.to_numeric(work[column], errors="coerce")

    # UTC -> Albuquerque local time; local calendar date is taken AFTER conversion.
    work["local_datetime"] = work["datetime"].dt.tz_convert(timezone)
    work["date"] = work["local_datetime"].dt.date
    # Count distinct absolute hour slots using the UTC timestamp so the
    # repeated hour on the autumn DST fall-back day counts as two slots
    # (25-hour local day).  Grouping tz-aware local timestamps directly can
    # raise an ambiguous-DST error in pandas during sorting/nunique.
    work["pm25_hour_slot_utc"] = work["datetime"].dt.floor("h").where(work["pm25"].notna())

    daily = (
        work.groupby(["location_id", "location", "date"], sort=True, dropna=False)
        .agg(
            pm25_mean=("pm25", "mean"),
            pm25_max=("pm25", "max"),
            pm25_min=("pm25", "min"),
            pm25_std=("pm25", "std"),
            pm25_readings=("pm25", "count"),
            temperature_mean=("temperature_c", "mean"),
            temperature_readings=("temperature_c", "count"),
            dew_point_mean=("dew_point_c", "mean"),
            dew_point_readings=("dew_point_c", "count"),
            station_pressure_mean=("station_pressure_hpa", "mean"),
            station_pressure_readings=("station_pressure_hpa", "count"),
            sea_level_pressure_mean=("sea_level_pressure_hpa", "mean"),
            sea_level_pressure_readings=("sea_level_pressure_hpa", "count"),
            wind_speed_mean=("wind_speed_ms", "mean"),
            wind_speed_readings=("wind_speed_ms", "count"),
            wind_direction_mean_deg=("wind_direction_deg", circular_mean_degrees),
            wind_direction_readings=("wind_direction_deg", "count"),
            pm25_distinct_local_hours=("pm25_hour_slot_utc", "nunique"),
        )
        .reset_index()
    )

    # Remove groups that contain no valid PM2.5 observation at all.
    empty_mask = daily["pm25_readings"] == 0
    if empty_mask.any():
        logger.warning("Removing %d empty daily groups with no PM2.5 readings", int(empty_mask.sum()))
        daily = daily.loc[~empty_mask].copy()

    expected_hours_map = {
        d: expected_hours_for_local_date(d, timezone) for d in daily["date"].unique()
    }
    expected_hours = daily["date"].map(expected_hours_map).astype(float)
    daily["pm25_coverage_fraction"] = np.where(
        expected_hours > 0,
        daily["pm25_distinct_local_hours"].astype(float) / expected_hours,
        np.nan,
    )
    daily = daily.drop(columns=["pm25_distinct_local_hours"])

    daily = daily[DAILY_OUTPUT_COLUMNS].sort_values(["location_id", "date"], kind="mergesort").reset_index(drop=True)
    for column in [
        "pm25_readings",
        "temperature_readings",
        "dew_point_readings",
        "station_pressure_readings",
        "sea_level_pressure_readings",
        "wind_speed_readings",
        "wind_direction_readings",
    ]:
        daily[column] = daily[column].astype("int64")

    logger.info(
        "Aggregated %d rows into %d daily records across %d locations (%s)",
        len(work),
        len(daily),
        daily["location_id"].nunique(),
        daily["date"].min() if len(daily) else "n/a",
    )
    return daily


def run_daily_aggregation(
    input_csv: Path = MERGED_HOURLY_CSV,
    output_csv: Path = DAILY_FEATURES_CSV,
    output_parquet: Path = DAILY_FEATURES_PARQUET,
    timezone: str = LOCAL_TIMEZONE,
    write_outputs: bool = True,
) -> pd.DataFrame:
    """Load merged hourly CSV, aggregate daily features and persist outputs."""
    if not input_csv.exists():
        raise FileNotFoundError(f"Merged hourly input not found: {input_csv}")
    merged = pd.read_csv(input_csv)
    daily = aggregate_daily_features(merged, timezone=timezone)
    if write_outputs:
        write_csv_and_parquet(daily, output_csv, output_parquet)
    return daily


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate daily PM2.5 and weather features.")
    parser.add_argument("--input", type=Path, default=MERGED_HOURLY_CSV, help="Merged hourly CSV.")
    parser.add_argument("--output-csv", type=Path, default=DAILY_FEATURES_CSV)
    parser.add_argument("--output-parquet", type=Path, default=DAILY_FEATURES_PARQUET)
    args = parser.parse_args()

    configure_logging()
    daily = run_daily_aggregation(
        input_csv=args.input,
        output_csv=args.output_csv,
        output_parquet=args.output_parquet,
    )
    logger.info("Daily aggregation complete: %d rows, %d columns", len(daily), len(daily.columns))


if __name__ == "__main__":
    main()
