"""Tests for data-quality validation helpers."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import numpy as np
import pandas as pd

from src.processing.validate_data import (
    build_daily_completeness_tables,
    build_missing_values_table,
)


def test_build_missing_values_table_counts_nulls() -> None:
    datasets = {
        "a": pd.DataFrame({"x": [1.0, np.nan, 3.0], "label": ["one", None, "three"]}),
        "b": pd.DataFrame({"y": [1, 2, 3, 4]}),
    }
    table = build_missing_values_table(datasets)
    row = table[(table["dataset"] == "a") & (table["column"] == "x")].iloc[0]
    assert row["rows"] == 3
    assert row["missing_count"] == 1
    assert row["missing_percent"] == round(100.0 * 1 / 3, 4)
    assert table[(table["dataset"] == "b")]["missing_count"].sum() == 0


def test_build_daily_completeness_tables_summarises_and_uses_dst_hours() -> None:
    daily = pd.DataFrame(
        {
            "location_id": [815, 815, 815],
            "location": ["South Valley"] * 3,
            "date": [date(2024, 3, 10), date(2024, 3, 11), date(2024, 3, 12)],
            "pm25_readings": [23, 24, 0],
            "pm25_coverage_fraction": [1.0, 1.0, 0.0],
            "temperature_readings": [23, 24, 0],
            "dew_point_readings": [23, 24, 0],
            "station_pressure_readings": [23, 23, 0],
            "sea_level_pressure_readings": [23, 24, 0],
            "wind_speed_readings": [23, 24, 0],
            "wind_direction_readings": [0, 20, 0],
        }
    )
    merged = pd.DataFrame({"datetime": pd.to_datetime(["2024-03-10T12:00:00Z"], utc=True)})
    by_location, by_day = build_daily_completeness_tables(daily, merged)

    assert len(by_day) == 3
    spring_day = by_day[by_day["date"] == date(2024, 3, 10)].iloc[0]
    assert spring_day["expected_hours"] == 23.0
    assert bool(spring_day["pm25_full_coverage"]) is True
    assert bool(spring_day["any_weather_variable_missing"]) is True

    summary = by_location.iloc[0]
    assert summary["daily_records"] == 3
    assert summary["full_pm25_coverage_days"] == 2
    assert summary["expected_days_in_span"] == 3
    assert summary["missing_dates_in_span"] == 0
    assert summary["days_with_zero_wind_direction"] == 2
