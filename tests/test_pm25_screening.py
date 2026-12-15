"""Tests for PM2.5 screening categories."""

from __future__ import annotations

from pathlib import Path

import pandas as pd
import pytest

from src.processing.pm25_screening import flag_pm25_quality


def test_flag_pm25_quality_boundaries_and_preserves_values(tmp_path: Path) -> None:
    input_csv = tmp_path / "pm25.csv"
    output_csv = tmp_path / "flagged.csv"
    pd.DataFrame(
        {
            "location_id": [815, 815, 815, 827],
            "location": ["South Valley", "South Valley", "South Valley", "Jefferson"],
            "datetime": [
                "2024-01-01T00:00:00Z",
                "2024-01-01T01:00:00Z",
                "2024-01-01T02:00:00Z",
                "2024-01-01T03:00:00Z",
            ],
            "pm25": [35.0, 35.1, 100.0, 100.1],
            "pm25_units": ["µg/m³"] * 4,
        }
    ).to_csv(input_csv, index=False)

    flagged = flag_pm25_quality(input_csv=input_csv, output_csv=output_csv)
    assert flagged["quality_flag"].tolist() == ["normal", "high", "high", "extreme"]
    # Extreme/high values are never deleted or altered.
    assert flagged["pm25"].tolist() == [35.0, 35.1, 100.0, 100.1]
    assert output_csv.exists()


def test_flag_pm25_quality_rejects_unexpected_units(tmp_path: Path) -> None:
    input_csv = tmp_path / "pm25.csv"
    pd.DataFrame(
        {
            "location_id": [815],
            "location": ["South Valley"],
            "datetime": ["2024-01-01T00:00:00Z"],
            "pm25": [5.0],
            "pm25_units": ["ppm"],
        }
    ).to_csv(input_csv, index=False)
    with pytest.raises(ValueError, match="unexpected units"):
        flag_pm25_quality(input_csv=input_csv, output_csv=tmp_path / "out.csv", write_output=False)
