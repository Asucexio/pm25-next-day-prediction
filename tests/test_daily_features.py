"""Tests for daily PM2.5 and weather feature generation."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from src.config import DAILY_OUTPUT_COLUMNS
from src.features.daily_features import (
    aggregate_daily_features,
    circular_mean_degrees,
    expected_hours_for_local_date,
    run_daily_aggregation,
)


def _merged_row(
    datetime_value: str,
    pm25: float | None,
    location_id: int = 815,
    location: str = "South Valley",
    **weather: float | None,
) -> dict[str, object]:
    row: dict[str, object] = {
        "location_id": location_id,
        "location": location,
        "datetime": datetime_value,
        "lat": 35.0,
        "lon": -106.6,
        "pm25": pm25,
        "pm25_units": "µg/m³",
        "weather_datetime_utc": datetime_value,
        "weather_offset_minutes": 0.0,
        "temperature_c": 20.0,
        "dew_point_c": 5.0,
        "station_pressure_hpa": 850.0,
        "sea_level_pressure_hpa": 1015.0,
        "altimeter_hpa": 1018.0,
        "wind_speed_ms": 2.0,
        "wind_direction_deg": 180.0,
        "wind_direction_status": "valid",
        "wind_measurement_code": "N",
    }
    row.update(weather)
    return row


def test_circular_mean_degrees_wraps_across_north() -> None:
    assert circular_mean_degrees([350.0, 10.0]) == pytest.approx(0.0, abs=1e-9)
    assert circular_mean_degrees([0.0, 90.0]) == pytest.approx(45.0)
    assert circular_mean_degrees([90.0, 90.0, 90.0]) == pytest.approx(90.0)
    # A single 0-degree reading must normalize to 0, not 360.
    assert circular_mean_degrees([0.0]) == pytest.approx(0.0)
    # Opposite directions cancel out -> undefined.
    assert np.isnan(circular_mean_degrees([0.0, 180.0]))
    assert np.isnan(circular_mean_degrees([]))
    assert np.isnan(circular_mean_degrees([np.nan, np.nan]))
    # Result is always in [0, 360).
    for direction in (0.0, 45.0, 180.0, 270.0, 359.9):
        mean = circular_mean_degrees([direction])
        assert 0.0 <= mean < 360.0


def test_expected_hours_handles_dst_transitions() -> None:
    assert expected_hours_for_local_date(date(2024, 3, 10), "America/Denver") == 23.0
    assert expected_hours_for_local_date(date(2024, 11, 3), "America/Denver") == 25.0
    assert expected_hours_for_local_date(date(2024, 6, 1), "America/Denver") == 24.0
    assert expected_hours_for_local_date(date(2023, 3, 12), "America/Denver") == 23.0


def test_aggregate_daily_features_uses_local_date_and_computes_stats() -> None:
    merged = pd.DataFrame(
        [
            # 2024-06-01 23:30 MDT (UTC 2024-06-02 05:30)
            _merged_row("2024-06-02T05:30:00Z", 10.0, wind_direction_deg=350.0, temperature_c=20.0),
            # 2024-06-02 00:30 MDT (UTC 2024-06-02 06:30)
            _merged_row("2024-06-02T06:30:00Z", 20.0, wind_direction_deg=10.0, temperature_c=22.0),
            _merged_row("2024-06-02T07:30:00Z", 30.0, wind_direction_deg=np.nan, temperature_c=np.nan),
            _merged_row("2024-06-02T07:30:00Z", 30.0, location_id=827, location="Jefferson"),
        ]
    )
    daily = aggregate_daily_features(merged)

    assert list(daily.columns) == DAILY_OUTPUT_COLUMNS
    assert len(daily) == 3

    june1 = daily[(daily["location_id"] == 815) & (daily["date"] == date(2024, 6, 1))].iloc[0]
    june2 = daily[(daily["location_id"] == 815) & (daily["date"] == date(2024, 6, 2))].iloc[0]
    other = daily[daily["location_id"] == 827].iloc[0]

    assert june1["pm25_mean"] == pytest.approx(10.0)
    assert june1["pm25_readings"] == 1
    assert june2["pm25_mean"] == pytest.approx(25.0)
    assert june2["pm25_max"] == pytest.approx(30.0)
    assert june2["pm25_min"] == pytest.approx(20.0)
    assert june2["pm25_std"] == pytest.approx(np.std([20.0, 30.0], ddof=1))
    assert june2["pm25_readings"] == 2
    assert june2["pm25_coverage_fraction"] == pytest.approx(2 / 24.0)

    # Single reading -> sample std undefined (NaN).
    assert np.isnan(june1["pm25_std"])
    # Weather means use only valid values and counts report valid observations.
    assert june2["temperature_mean"] == pytest.approx(22.0)
    assert june2["temperature_readings"] == 1
    assert june2["wind_direction_readings"] == 1
    assert june2["wind_direction_mean_deg"] == pytest.approx(10.0)
    # Circular mean across north of 350 and 10 in June 1? That only has 350.
    assert june1["wind_direction_mean_deg"] == pytest.approx(350.0)
    assert june1["temperature_mean"] == pytest.approx(20.0)
    assert other["pm25_readings"] == 1


def test_aggregate_daily_features_circular_mean_across_days() -> None:
    merged = pd.DataFrame(
        [
            _merged_row("2024-06-02T06:00:00Z", 1.0, wind_direction_deg=350.0),
            _merged_row("2024-06-02T07:00:00Z", 2.0, wind_direction_deg=10.0),
        ]
    )
    daily = aggregate_daily_features(merged)
    assert daily.loc[0, "wind_direction_mean_deg"] == pytest.approx(0.0, abs=1e-9)
    assert daily.loc[0, "wind_direction_readings"] == 2


def test_aggregate_daily_features_dst_fall_back_counts_repeated_hour() -> None:
    merged = pd.DataFrame(
        [
            # 2024-11-03 01:30 MDT (UTC 07:30) and 01:30 MST (UTC 08:30): same local hour repeated
            _merged_row("2024-11-03T07:30:00Z", 10.0),
            _merged_row("2024-11-03T08:30:00Z", 20.0),
            _merged_row("2024-11-03T09:30:00Z", 30.0),
        ]
    )
    daily = aggregate_daily_features(merged)
    row = daily.iloc[0]
    assert row["date"] == date(2024, 11, 3)
    assert row["pm25_readings"] == 3
    # Three distinct UTC hour slots out of the 25 local hours on fall-back day.
    assert row["pm25_coverage_fraction"] == pytest.approx(3 / 25.0)


def test_aggregate_daily_features_spring_forward_expected_hours() -> None:
    merged = pd.DataFrame(
        [
            _merged_row("2024-03-10T07:30:00Z", 10.0),
            _merged_row("2024-03-10T08:30:00Z", 12.0),
        ]
    )
    daily = aggregate_daily_features(merged)
    assert daily.iloc[0]["date"] == date(2024, 3, 10)
    assert daily.iloc[0]["pm25_coverage_fraction"] == pytest.approx(2 / 23.0)


def test_aggregate_daily_features_removes_empty_groups() -> None:
    merged = pd.DataFrame(
        [
            _merged_row("2024-06-02T06:30:00Z", None),
            _merged_row("2024-06-02T07:30:00Z", 5.0),
        ]
    )
    daily = aggregate_daily_features(merged)
    assert len(daily) == 1
    assert daily.loc[0, "pm25_readings"] == 1
    assert daily.loc[0, "pm25_mean"] == pytest.approx(5.0)


def test_run_daily_aggregation_writes_csv_and_parquet(tmp_path: Path) -> None:
    input_csv = tmp_path / "merged.csv"
    pd.DataFrame(
        [
            _merged_row("2024-06-02T06:30:00Z", 5.0),
            _merged_row("2024-06-02T07:30:00Z", 7.0),
        ]
    ).to_csv(input_csv, index=False)
    output_csv = tmp_path / "daily.csv"
    output_parquet = tmp_path / "daily.parquet"
    daily = run_daily_aggregation(
        input_csv=input_csv,
        output_csv=output_csv,
        output_parquet=output_parquet,
        write_outputs=True,
    )
    assert len(daily) == 1
    assert output_csv.exists()
    assert output_parquet.exists()
    read_back = pd.read_parquet(output_parquet)
    assert len(read_back) == 1
    assert read_back.loc[0, "pm25_max"] == pytest.approx(7.0)
