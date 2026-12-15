"""Tests for NOAA GHCNh historical weather processing."""

from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from src.config import WEATHER_VARIABLES
from src.processing.noaa_historical import (
    classify_quality,
    clean_noaa_frame,
    process_noaa_files,
    read_noaa_psv,
    required_raw_columns,
    summarize_intervals,
)


def _raw_row(datetime_value: str, **values: tuple[str, str, str]) -> dict[str, str]:
    """Build one raw GHCNh row with defaults for all required columns.

    ``values`` maps a source variable name to ``(value, quality_code, source_code)``.
    """
    row = {column: "" for column in required_raw_columns()}
    row["STATION"] = "TESTSTATION"
    row["Station_name"] = "TEST STATION"
    row["DATE"] = datetime_value
    for variable in WEATHER_VARIABLES:
        col = variable.source_column
        if col in values:
            value, quality, source = values[col]
            row[col] = value
            row[f"{col}_Quality_Code"] = quality
            row[f"{col}_Source_Code"] = source
    wind_measurement = values.get("wind_measurement", ("", "", ""))[0]
    row["wind_direction_Measurement_Code"] = wind_measurement
    return row


def _raw_frame(rows: list[dict[str, str]]) -> pd.DataFrame:
    return pd.DataFrame(rows, columns=required_raw_columns())


def test_classify_quality_is_source_dependent() -> None:
    # NCEI legacy source 343: 5 is accepted, 2/3 rejected.
    assert classify_quality("343", "5") == (True, "qc_passed")
    assert classify_quality("343", "A") == (True, "qc_passed")
    assert classify_quality("343", "2")[0] is False
    assert classify_quality("343", "3")[0] is False
    # ICAO legacy source 223: 1/4 accepted, 5/2/3 rejected.
    assert classify_quality("223", "1") == (True, "qc_passed")
    assert classify_quality("223", "4") == (True, "qc_passed")
    assert classify_quality("223", "5")[0] is False
    assert classify_quality("223", "2")[0] is False
    assert classify_quality("223", "3")[0] is False
    # Blank QC is undefined in GHCNh Table 3 -> retained but flagged.
    accepted, reason = classify_quality("223", "")
    assert accepted is True
    assert reason == "blank_qc_retained"
    # Unknown source cannot be interpreted -> retained as unverified.
    accepted, reason = classify_quality("999", "1")
    assert accepted is True
    assert reason == "unknown_source_retained"


def test_clean_noaa_applies_qc_sentinels_and_wind_rules() -> None:
    rows = [
        _raw_row(
            "2024-06-16T18:00:00",
            temperature=("25.0", "5", "343"),
            dew_point_temperature=("5.0", "1", "223"),
            station_level_pressure=("850.0", "4", "343"),
            sea_level_pressure=("999.0", "5", "343"),  # legitimate 999.0
            altimeter=("99999", "5", "343"),  # sentinel -> missing
            wind_speed=("0.0", "5", "343"),
            wind_direction=("999", "5", "343"),
            wind_measurement=("C", "", ""),
        ),
        _raw_row(
            "2024-06-16T18:08:00",
            temperature=("26.0", "2", "343"),  # suspect -> rejected
            dew_point_temperature=("6.0", "5", "343"),
            station_level_pressure=("200.0", "4", "343"),  # out of range
            wind_speed=("3.0", "5", "343"),
            wind_direction=("999", "5", "343"),
            wind_measurement=("V", "", ""),
        ),
        _raw_row(
            "2024-06-16T18:52:00",
            temperature=("27.0", "A", "343"),
            wind_speed=("4.0", "5", "343"),
            wind_direction=("180", "5", "343"),
            wind_measurement=("N", "", ""),
        ),
    ]

    weather, exclusions, qc = clean_noaa_frame(_raw_frame(rows))

    # Rows are preserved even when individual values are excluded.
    assert len(weather) == 3
    assert weather.loc[0, "temperature_c"] == pytest.approx(25.0)
    assert weather.loc[0, "dew_point_c"] == pytest.approx(5.0)
    assert weather.loc[0, "station_pressure_hpa"] == pytest.approx(850.0)
    assert weather.loc[0, "sea_level_pressure_hpa"] == pytest.approx(999.0)
    assert np.isnan(weather.loc[0, "altimeter_hpa"])
    # Wind direction 999 is not a bearing; status is calm and speed is kept.
    assert np.isnan(weather.loc[0, "wind_direction_deg"])
    assert weather.loc[0, "wind_direction_status"] == "calm"
    assert weather.loc[0, "wind_speed_ms"] == pytest.approx(0.0)

    # Row 2: suspect temperature and out-of-range pressure become missing.
    assert np.isnan(weather.loc[1, "temperature_c"])
    assert np.isnan(weather.loc[1, "station_pressure_hpa"])
    assert weather.loc[1, "dew_point_c"] == pytest.approx(6.0)
    assert weather.loc[1, "wind_direction_status"] == "variable"
    assert weather.loc[1, "wind_speed_ms"] == pytest.approx(3.0)

    # Row 3: accepted direction.
    assert weather.loc[2, "temperature_c"] == pytest.approx(27.0)
    assert weather.loc[2, "wind_direction_deg"] == pytest.approx(180.0)
    assert weather.loc[2, "wind_direction_status"] == "valid"
    assert weather.loc[2, "wind_measurement_code"] == "N"

    reasons = set(exclusions["reason"])
    assert "qc_suspect" in reasons
    assert "missing_value_sentinel" in reasons
    assert "out_of_physical_range" in reasons
    assert "invalid_wind_direction_999_not_a_bearing" in reasons
    assert "invalid_timestamp" not in reasons
    assert len(qc) > 0


def test_clean_noaa_wind_999_with_normal_code_is_missing() -> None:
    row = _raw_row(
        "2024-01-01T00:00:00",
        wind_speed=("1.0", "5", "343"),
        wind_direction=("999", "5", "343"),
        wind_measurement=("N", "", ""),
    )
    weather, exclusions, _ = clean_noaa_frame(_raw_frame([row]))
    assert np.isnan(weather.loc[0, "wind_direction_deg"])
    assert weather.loc[0, "wind_direction_status"] == "missing"
    assert exclusions["reason"].tolist() == ["invalid_wind_direction_999_not_a_bearing"]


def test_clean_noaa_removes_invalid_and_duplicate_timestamps() -> None:
    rows = [
        _raw_row("not-a-date", temperature=("10.0", "5", "343")),
        _raw_row("2024-01-01T00:00:00", temperature=("11.0", "5", "343")),
        _raw_row("2024-01-01T00:00:00", temperature=("12.0", "5", "343")),
        _raw_row("2024-01-01T00:52:00", temperature=("13.0", "5", "343")),
    ]
    weather, exclusions, _ = clean_noaa_frame(_raw_frame(rows))
    assert len(weather) == 2
    assert weather["temperature_c"].tolist() == [11.0, 13.0]
    assert (exclusions["reason"] == "invalid_timestamp").sum() == 1
    assert (exclusions["reason"] == "duplicate_timestamp").sum() == 1


def test_clean_noaa_rejects_non_numeric_and_blank_is_missing() -> None:
    rows = [
        _raw_row("2024-01-01T00:00:00", temperature=("abc", "5", "343")),
        _raw_row("2024-01-01T00:52:00"),
    ]
    weather, exclusions, _ = clean_noaa_frame(_raw_frame(rows))
    assert weather["temperature_c"].isna().all()
    assert (exclusions["reason"] == "non_numeric_value").sum() == 1
    # Blank cells are missing, not exclusions.
    assert len(exclusions) == 1


def test_read_noaa_psv_and_process_files_with_reports(tmp_path: Path) -> None:
    rows = [
        _raw_row("2024-01-01T00:00:00", temperature=("5.0", "5", "343")),
        _raw_row("2024-01-01T00:52:00", temperature=("6.0", "5", "343")),
        _raw_row("2024-01-01T01:00:00", temperature=("7.0", "5", "343")),
    ]
    raw_path = tmp_path / "GHCNh_TEST_2024.psv"
    _raw_frame(rows).to_csv(raw_path, sep="|", index=False)

    raw = read_noaa_psv(raw_path)
    assert len(raw) == 3

    result = process_noaa_files(
        files=[raw_path],
        output_csv=tmp_path / "weather.csv",
        output_parquet=tmp_path / "weather.parquet",
        exclusions_csv=tmp_path / "exclusions.csv",
        qc_combinations_csv=tmp_path / "qc.csv",
        report_md=tmp_path / "report.md",
        summary_json=tmp_path / "summary.json",
        write_outputs=True,
    )
    assert len(result.weather) == 3
    assert (tmp_path / "weather.csv").exists()
    assert (tmp_path / "weather.parquet").exists()
    report = (tmp_path / "report.md").read_text(encoding="utf-8")
    assert "not continuous hourly coverage" in report.lower()
    summary = result.summary
    top_intervals = {item["interval_minutes"]: item["count"] for item in summary["overall_interval_summary"]["top_intervals_minutes"]}
    assert top_intervals.get(8.0) == 1
    assert top_intervals.get(52.0) == 1
    assert summary["totals"]["raw_rows"] == 3
    assert summary["totals"]["output_rows"] == 3


def test_read_noaa_psv_missing_columns_raises(tmp_path: Path) -> None:
    bad_path = tmp_path / "bad.psv"
    pd.DataFrame({"DATE": ["2024-01-01T00:00:00"]}).to_csv(bad_path, sep="|", index=False)
    with pytest.raises(ValueError, match="missing required GHCNh columns"):
        read_noaa_psv(bad_path)


def test_summarize_intervals_reports_actual_spacing() -> None:
    times = pd.Series(
        [
            "2024-01-01T00:00:00Z",
            "2024-01-01T00:52:00Z",
            "2024-01-01T01:00:00Z",
            "2024-01-01T02:00:00Z",
            "2024-01-01T04:00:00Z",
        ]
    )
    summary = summarize_intervals(times)
    assert summary["observations"] == 5
    interval_counts = {
        item["interval_minutes"]: item["count"] for item in summary["top_intervals_minutes"]
    }
    assert interval_counts == {60.0: 1, 8.0: 1, 52.0: 1, 120.0: 1}
    assert summary["interval_minutes"]["min"] == 8.0
    assert summary["interval_minutes"]["max"] == 120.0
    assert summary["gaps_gt_60min"] == 1
    assert summary["gaps_gt_6h"] == 0
