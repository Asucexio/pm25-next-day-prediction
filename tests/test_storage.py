"""Tests for CSV/Parquet storage and equivalence verification."""

from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from src.storage import (
    verify_csv_parquet,
    write_csv_and_parquet,
    write_parquet,
    write_verification_report,
    verification_report_markdown,
)


def _sample_frame() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "location_id": [815, 815, 827],
            "location": ["South Valley", "South Valley", "Jefferson"],
            "datetime_utc": pd.to_datetime(
                ["2024-01-01T00:00:00Z", "2024-01-01T01:00:00Z", "2024-01-01T02:00:00Z"],
                utc=True,
            ),
            "temperature_c": [10.5, np.nan, -2.0],
            "pm25": [5.0, 12.5, 0.0],
            "date": ["2024-01-01", "2024-01-01", "2024-01-01"],
        }
    )


def test_write_csv_and_parquet_creates_nested_dirs_and_roundtrips(tmp_path: Path) -> None:
    csv_path = tmp_path / "nested" / "dir" / "data.csv"
    parquet_path = tmp_path / "nested" / "dir" / "data.parquet"
    frame = _sample_frame()
    write_csv_and_parquet(frame, csv_path, parquet_path)
    assert csv_path.exists()
    assert parquet_path.exists()

    csv_df = pd.read_csv(csv_path)
    parquet_df = pd.read_parquet(parquet_path)
    assert len(csv_df) == len(parquet_df) == 3
    assert list(csv_df.columns) == list(parquet_df.columns)

    result = verify_csv_parquet(
        name="sample",
        csv_path=csv_path,
        parquet_path=parquet_path,
        datetime_columns=("datetime_utc",),
        date_columns=("date",),
        key_columns=("location_id", "datetime_utc"),
    )
    assert result.passed is True
    assert result.issues == []
    assert max(result.max_numeric_diff.values()) == pytest.approx(0.0)


def test_verify_csv_parquet_detects_value_mismatch(tmp_path: Path) -> None:
    csv_path = tmp_path / "data.csv"
    parquet_path = tmp_path / "data.parquet"
    frame = _sample_frame()
    write_csv_and_parquet(frame, csv_path, parquet_path)

    altered = frame.copy()
    altered.loc[0, "pm25"] = 999.0
    write_parquet(altered, parquet_path)

    result = verify_csv_parquet(
        name="altered",
        csv_path=csv_path,
        parquet_path=parquet_path,
        datetime_columns=("datetime_utc",),
        date_columns=("date",),
        key_columns=("location_id", "datetime_utc"),
    )
    assert result.passed is False
    assert any("pm25" in issue for issue in result.issues)

    with pytest.raises(AssertionError, match="verification failed"):
        verify_csv_parquet(
            name="altered",
            csv_path=csv_path,
            parquet_path=parquet_path,
            datetime_columns=("datetime_utc",),
            date_columns=("date",),
            key_columns=("location_id", "datetime_utc"),
            raise_on_failure=True,
        )


def test_verify_csv_parquet_detects_row_and_column_mismatches(tmp_path: Path) -> None:
    csv_path = tmp_path / "data.csv"
    parquet_path = tmp_path / "data.parquet"
    frame = _sample_frame()
    write_csv_and_parquet(frame, csv_path, parquet_path)
    write_parquet(frame.iloc[:2], parquet_path)
    result = verify_csv_parquet(
        name="rows",
        csv_path=csv_path,
        parquet_path=parquet_path,
        datetime_columns=("datetime_utc",),
    )
    assert result.passed is False
    assert any("row count differs" in issue for issue in result.issues)

    write_parquet(frame.drop(columns=["pm25"]), parquet_path)
    result = verify_csv_parquet(
        name="columns",
        csv_path=csv_path,
        parquet_path=parquet_path,
        datetime_columns=("datetime_utc",),
    )
    assert result.passed is False
    assert any("columns differ" in issue for issue in result.issues)


def test_verify_csv_parquet_missing_files_raises(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        verify_csv_parquet(
            name="missing",
            csv_path=tmp_path / "x.csv",
            parquet_path=tmp_path / "x.parquet",
        )


def test_verification_report_renders_and_writes(tmp_path: Path) -> None:
    csv_path = tmp_path / "data.csv"
    parquet_path = tmp_path / "data.parquet"
    write_csv_and_parquet(_sample_frame(), csv_path, parquet_path)
    result = verify_csv_parquet(
        name="sample",
        csv_path=csv_path,
        parquet_path=parquet_path,
        datetime_columns=("datetime_utc",),
    )
    markdown = verification_report_markdown([result])
    assert "sample" in markdown
    assert "PASSED" in markdown
    report_path = tmp_path / "verification.md"
    write_verification_report([result], report_path)
    assert report_path.exists()
    assert "PASSED" in report_path.read_text(encoding="utf-8")
