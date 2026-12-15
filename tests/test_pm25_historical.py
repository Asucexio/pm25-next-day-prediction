"""Tests for historical OpenAQ PM2.5 extraction."""

from __future__ import annotations

from pathlib import Path

import pandas as pd
import pytest

from src.processing.pm25_historical import extract_pm25_archives


def _write_archive(path: Path, rows: list[dict[str, object]]) -> None:
    pd.DataFrame(rows).to_csv(path, index=False, compression="gzip")


def test_extract_pm25_filters_dedupes_and_records_exclusions(tmp_path: Path) -> None:
    raw_dir = tmp_path / "raw"
    raw_dir.mkdir()
    base = {
        "location_id": 815,
        "location": "South Valley",
        "datetime": "2022-01-01T08:00:00-07:00",
        "lat": 35.0,
        "lon": -106.6,
        "parameter": "pm25",
        "units": "µg/m³",
        "value": 5.0,
    }
    rows_file1 = [
        dict(base),
        dict(base),  # exact duplicate (location_id, datetime)
        {**base, "location_id": 999, "location": "Other Place"},
        {**base, "location_id": 827, "location": "Jefferson", "parameter": "no2"},
        {**base, "location_id": 827, "location": "Jefferson", "units": "ppm"},
        {**base, "location_id": 827, "location": "Jefferson", "datetime": "not-a-timestamp"},
        {**base, "location_id": 827, "location": "Jefferson", "value": "not-a-number"},
        {**base, "location_id": 827, "location": "Jefferson", "value": -2.5},
    ]
    rows_file2 = [
        {
            **base,
            "location_id": 827,
            "location": "Jefferson",
            "datetime": "2022-01-01T09:00:00-07:00",
            "value": 12.5,
        },
        {
            **base,
            "location_id": 2178,
            "location": "Del Norte",
            "datetime": "2022-01-01T10:00:00-07:00",
            "value": 120.0,  # high/extreme values must be preserved
        },
        {
            **base,
            "location_id": 815,
            "location": "South Valley",
            "datetime": "2022-01-01T08:00:00-07:00",
            "value": 5.0,
        },
    ]
    _write_archive(raw_dir / "location-815-2022.csv.gz", rows_file1)
    _write_archive(raw_dir / "location-827-2022.csv.gz", rows_file2)

    output_csv = tmp_path / "pm25.csv"
    report_md = tmp_path / "report.md"
    summary_json = tmp_path / "summary.json"
    result = extract_pm25_archives(
        raw_dir=raw_dir,
        output_csv=output_csv,
        report_md=report_md,
        summary_json=summary_json,
        write_outputs=True,
    )

    totals = result.summary["totals"]
    assert totals["files_found"] == 2
    assert totals["files_failed"] == 0
    assert totals["non_target_location_rows"] == 1
    assert totals["non_pm25_rows"] == 1
    assert totals["unexpected_unit_rows"] == 1
    assert totals["invalid_timestamp_rows"] == 1
    assert totals["invalid_or_missing_value_rows"] == 1
    assert totals["negative_value_rows"] == 1
    # Duplicate occurs twice: within file1 and across file1/file2.
    assert totals["duplicate_location_timestamp_rows"] == 2

    pm25 = result.pm25
    assert len(pm25) == 3
    assert pm25["pm25"].tolist() == [5.0, 12.5, 120.0]
    assert (pm25["pm25_units"] == "µg/m³").all()
    assert pm25["datetime"].dt.tz is not None
    assert pm25["datetime"].iloc[0] == pd.Timestamp("2022-01-01T15:00:00Z")
    assert sorted(pm25["location"].unique().tolist()) == ["Del Norte", "Jefferson", "South Valley"]
    assert output_csv.exists()
    assert (tmp_path / "summary.json").exists()
    report_text = report_md.read_text(encoding="utf-8")
    assert "Valid PM2.5 records written: **3**" in report_text
    assert "Duplicate (location_id, datetime)" in report_text


def test_extract_pm25_missing_directory_raises(tmp_path: Path) -> None:
    empty_dir = tmp_path / "empty"
    empty_dir.mkdir()
    with pytest.raises(FileNotFoundError):
        extract_pm25_archives(
            raw_dir=empty_dir,
            output_csv=tmp_path / "out.csv",
            report_md=tmp_path / "report.md",
            summary_json=tmp_path / "summary.json",
            write_outputs=False,
        )
