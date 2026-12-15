"""Tests for the historical PySpark daily ETL and Pandas comparison."""

from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from src.features.daily_features import aggregate_daily_features
from src.processing.spark_historical_etl import (
    SPARK_DAILY_OUTPUT_COLUMNS,
    compare_spark_with_pandas,
    run_spark_etl,
    validate_input_schema,
)
from src.storage import write_parquet


def _merged_frame() -> pd.DataFrame:
    rows = [
        {
            "location_id": 815,
            "location": "South Valley",
            "datetime": "2024-06-02T06:30:00Z",
            "pm25": 10.0,
            "temperature_c": 20.0,
            "dew_point_c": 5.0,
            "station_pressure_hpa": 850.0,
            "sea_level_pressure_hpa": 1015.0,
            "altimeter_hpa": 1018.0,
            "wind_speed_ms": 2.0,
            "wind_direction_deg": 350.0,
        },
        {
            "location_id": 815,
            "location": "South Valley",
            "datetime": "2024-06-02T07:30:00Z",
            "pm25": 20.0,
            "temperature_c": 22.0,
            "dew_point_c": 6.0,
            "station_pressure_hpa": np.nan,
            "sea_level_pressure_hpa": 1014.0,
            "altimeter_hpa": 1017.0,
            "wind_speed_ms": 3.0,
            "wind_direction_deg": 10.0,
        },
        {
            "location_id": 827,
            "location": "Jefferson",
            "datetime": "2024-06-02T08:30:00Z",
            "pm25": 5.0,
            "temperature_c": 21.0,
            "dew_point_c": 5.0,
            "station_pressure_hpa": 850.0,
            "sea_level_pressure_hpa": 1015.0,
            "altimeter_hpa": 1018.0,
            "wind_speed_ms": 1.0,
            "wind_direction_deg": np.nan,
        },
        {
            "location_id": 815,
            "location": "South Valley",
            "datetime": "2024-11-03T07:30:00Z",
            "pm25": 1.0,
            "temperature_c": 10.0,
            "dew_point_c": 0.0,
            "station_pressure_hpa": 850.0,
            "sea_level_pressure_hpa": 1015.0,
            "altimeter_hpa": 1018.0,
            "wind_speed_ms": 2.0,
            "wind_direction_deg": 90.0,
        },
        {
            "location_id": 815,
            "location": "South Valley",
            "datetime": "2024-11-03T08:30:00Z",
            "pm25": 2.0,
            "temperature_c": 11.0,
            "dew_point_c": 1.0,
            "station_pressure_hpa": 850.0,
            "sea_level_pressure_hpa": 1015.0,
            "altimeter_hpa": 1018.0,
            "wind_speed_ms": 2.0,
            "wind_direction_deg": 90.0,
        },
    ]
    frame = pd.DataFrame(rows)
    frame["datetime"] = pd.to_datetime(frame["datetime"], utc=True)
    return frame


def test_validate_input_schema_rejects_missing_and_wrong_types() -> None:
    from pyspark.sql import types as T

    class FakeFrame:
        def __init__(self, fields: list[T.StructField]) -> None:
            self.schema = T.StructType(fields)

    def make_fields(**overrides: T.DataType) -> list[T.StructField]:
        types_map: dict[str, T.DataType] = {
            "location_id": T.LongType(),
            "location": T.StringType(),
            "datetime": T.TimestampType(),
            "pm25": T.DoubleType(),
            "temperature_c": T.DoubleType(),
            "dew_point_c": T.DoubleType(),
            "station_pressure_hpa": T.DoubleType(),
            "sea_level_pressure_hpa": T.DoubleType(),
            "altimeter_hpa": T.DoubleType(),
            "wind_speed_ms": T.DoubleType(),
            "wind_direction_deg": T.DoubleType(),
        }
        types_map.update(overrides)
        return [T.StructField(name, data_type, True) for name, data_type in types_map.items()]

    validate_input_schema(FakeFrame(make_fields()))

    missing = make_fields()
    missing = [field for field in missing if field.name != "pm25"]
    with pytest.raises(ValueError, match="missing required column 'pm25'"):
        validate_input_schema(FakeFrame(missing))

    wrong_type = make_fields(datetime=T.StringType())
    with pytest.raises(ValueError, match="should be timestamp"):
        validate_input_schema(FakeFrame(wrong_type))


def test_compare_spark_with_pandas_detects_mismatch() -> None:
    merged = _merged_frame()
    pandas_daily = aggregate_daily_features(merged)
    spark_like = pandas_daily.copy()
    spark_like["date"] = pd.to_datetime(spark_like["date"]).dt.date

    passed = compare_spark_with_pandas(spark_like, pandas_daily)
    assert passed.passed is True
    assert passed.columns_match is True
    assert passed.keys_match is True
    assert passed.issues == []

    tampered = spark_like.copy()
    tampered.loc[0, "pm25_mean"] = tampered.loc[0, "pm25_mean"] + 1.0
    failed = compare_spark_with_pandas(tampered, pandas_daily)
    assert failed.passed is False
    assert any("pm25_mean" in issue for issue in failed.issues)

    missing_row = spark_like.iloc[:-1].copy()
    failed_rows = compare_spark_with_pandas(missing_row, pandas_daily)
    assert failed_rows.passed is False
    assert any("row count differs" in issue for issue in failed_rows.issues)


def test_spark_etl_matches_pandas_and_writes_outputs(tmp_path: Path) -> None:
    merged = _merged_frame()
    input_parquet = tmp_path / "merged.parquet"
    pandas_csv = tmp_path / "daily_features.csv"
    spark_output = tmp_path / "spark_daily_features.parquet"
    report_path = tmp_path / "spark_vs_pandas_comparison.md"

    write_parquet(merged, input_parquet)
    pandas_daily = aggregate_daily_features(merged)
    pandas_daily.to_csv(pandas_csv, index=False)

    result = run_spark_etl(
        input_parquet=input_parquet,
        pandas_daily_csv=pandas_csv,
        output_parquet=spark_output,
        report_path=report_path,
    )

    assert result.passed is True
    assert result.spark_rows == len(pandas_daily) == 3
    assert result.pandas_rows == 3
    assert result.columns_match is True
    assert result.keys_match is True
    assert report_path.exists()
    assert "PASSED" in report_path.read_text(encoding="utf-8")
    assert spark_output.exists()

    read_back = pd.read_parquet(spark_output)
    assert list(read_back.columns) == SPARK_DAILY_OUTPUT_COLUMNS
    assert len(read_back) == 3
    # Sample std is null for the one-reading group in both engines.
    single = read_back[(read_back["location_id"] == 827)].iloc[0]
    assert pd.isna(single["pm25_std"])
    assert pd.isna(single["wind_direction_mean_deg"])
    # Fall-back day coverage uses the 25-hour denominator.
    fall_back = read_back[
        (read_back["location_id"] == 815)
        & (pd.to_datetime(read_back["date"]).dt.date.astype(str) == "2024-11-03")
    ].iloc[0]
    assert fall_back["pm25_coverage_fraction"] == pytest.approx(2 / 25.0)
