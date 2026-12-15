"""Tests for historical PM2.5 and NOAA weather merging."""

from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from src.config import MERGED_OUTPUT_COLUMNS
from src.processing.merge_historical import (
    merge_pm25_weather,
    run_merge,
)


def _pm25(rows: list[dict[str, object]]) -> pd.DataFrame:
    return pd.DataFrame(rows)


def _weather(rows: list[dict[str, object]]) -> pd.DataFrame:
    defaults = {
        "station_id": "TEST",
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
    frame = pd.DataFrame(rows)
    for column, value in defaults.items():
        if column not in frame.columns and column != "datetime_utc":
            frame[column] = value
    frame["datetime_utc"] = pd.to_datetime(frame["datetime_utc"], utc=True)
    return frame


def test_merge_selects_nearest_weather_and_records_offset() -> None:
    pm25 = _pm25(
        [
            {
                "location_id": 815,
                "location": "South Valley",
                "datetime": "2024-01-01T10:00:00Z",
                "lat": 35.0,
                "lon": -106.6,
                "pm25": 8.0,
                "pm25_units": "µg/m³",
            },
            {
                "location_id": 827,
                "location": "Jefferson",
                "datetime": "2024-01-01T10:00:00Z",
                "lat": 35.1,
                "lon": -106.6,
                "pm25": 6.0,
                "pm25_units": "µg/m³",
            },
        ]
    )
    weather = _weather(
        [
            {"datetime_utc": "2024-01-01T09:52:00Z", "temperature_c": 15.0},
            {"datetime_utc": "2024-01-01T10:05:00Z", "temperature_c": 16.0},
            {"datetime_utc": "2024-01-01T12:00:00Z", "temperature_c": 18.0},
        ]
    )

    result = merge_pm25_weather(pm25, weather, tolerance="30min")
    merged = result.merged

    assert list(merged.columns) == MERGED_OUTPUT_COLUMNS
    assert len(merged) == 2
    assert result.summary["unmatched_records"] == 0
    # 10:05Z (5 min later) is nearer than 09:52Z (8 min earlier).
    assert (merged["weather_datetime_utc"] == pd.Timestamp("2024-01-01T10:05:00Z")).all()
    assert (merged["temperature_c"] == 16.0).all()
    assert (merged["weather_offset_minutes"] == -5.0).all()

    # Only one weather observation at 09:52Z -> positive offset (weather earlier).
    result2 = merge_pm25_weather(pm25.iloc[[0]], weather.iloc[[0]], tolerance="30min")
    assert result2.merged.loc[0, "weather_offset_minutes"] == 8.0


def test_merge_tolerance_and_unmatched_rows_are_kept() -> None:
    pm25 = _pm25(
        [
            {
                "location_id": 815,
                "location": "South Valley",
                "datetime": "2024-01-01T10:00:00Z",
                "lat": 35.0,
                "lon": -106.6,
                "pm25": 8.0,
                "pm25_units": "µg/m³",
            }
        ]
    )
    weather = _weather([{"datetime_utc": "2024-01-01T10:45:00Z", "temperature_c": 21.0}])

    with_tight = merge_pm25_weather(pm25, weather, tolerance="30min")
    assert with_tight.summary["matched_records"] == 0
    assert with_tight.summary["unmatched_records"] == 1
    assert len(with_tight.unmatched) == 1
    row = with_tight.merged.iloc[0]
    assert pd.isna(row["weather_datetime_utc"])
    assert pd.isna(row["temperature_c"])
    assert pd.isna(row["weather_offset_minutes"])
    # PM2.5 row itself is preserved.
    assert row["pm25"] == 8.0

    with_wide = merge_pm25_weather(pm25, weather, tolerance="60min")
    assert with_wide.summary["matched_records"] == 1
    assert with_wide.merged.loc[0, "temperature_c"] == 21.0
    assert with_wide.merged.loc[0, "weather_offset_minutes"] == -45.0


def test_merge_rejects_invalid_configuration() -> None:
    pm25 = _pm25(
        [
            {
                "location_id": 815,
                "location": "South Valley",
                "datetime": "2024-01-01T10:00:00Z",
                "lat": 35.0,
                "lon": -106.6,
                "pm25": 8.0,
                "pm25_units": "µg/m³",
            }
        ]
    )
    weather = _weather([{"datetime_utc": "2024-01-01T10:00:00Z"}])
    with pytest.raises(ValueError):
        merge_pm25_weather(pm25, weather, tolerance="0min")
    with pytest.raises(ValueError):
        merge_pm25_weather(pm25, weather, direction="sideways")


def test_run_merge_loads_dedupes_and_writes_outputs(tmp_path: Path) -> None:
    pm25_path = tmp_path / "pm25.csv"
    weather_path = tmp_path / "weather.csv"
    pm25 = pd.DataFrame(
        [
            {
                "location_id": 815,
                "location": "South Valley",
                "datetime": "2024-01-01T10:00:00+00:00",
                "lat": 35.0,
                "lon": -106.6,
                "pm25": 8.0,
                "pm25_units": "µg/m³",
            },
            {
                "location_id": 815,
                "location": "South Valley",
                "datetime": "2024-01-01T10:00:00+00:00",
                "lat": 35.0,
                "lon": -106.6,
                "pm25": 99.0,  # duplicate key -> first kept
                "pm25_units": "µg/m³",
            },
        ]
    )
    pm25.to_csv(pm25_path, index=False)
    _weather(
        [
            {"datetime_utc": "2024-01-01T10:00:00Z", "temperature_c": 20.0},
            {"datetime_utc": "2024-01-01T10:00:00Z", "temperature_c": 99.0},
        ]
    ).to_csv(weather_path, index=False)

    result = run_merge(
        pm25_path=pm25_path,
        weather_path=weather_path,
        output_csv=tmp_path / "merged.csv",
        output_parquet=tmp_path / "merged.parquet",
        report_md=tmp_path / "merge_report.md",
        summary_json=tmp_path / "merge_summary.json",
        unmatched_csv=tmp_path / "unmatched.csv",
        write_outputs=True,
    )
    assert result.summary["pm25_duplicates_removed"] == 1
    assert result.summary["weather_duplicates_removed"] == 1
    assert len(result.merged) == 1
    assert result.merged.loc[0, "pm25"] == 8.0
    assert result.merged.loc[0, "temperature_c"] == 20.0
    assert (tmp_path / "merged.csv").exists()
    assert (tmp_path / "merged.parquet").exists()
    assert (tmp_path / "unmatched.csv").exists()
    assert "Matching method" in (tmp_path / "merge_report.md").read_text(encoding="utf-8")
