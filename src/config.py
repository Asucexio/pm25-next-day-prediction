"""Central configuration for the Week 2 PM2.5 data engineering pipeline.

All paths are derived from the project root so the pipeline runs from any
checkout location.  Values that describe data sources, cleaning rules and
feature definitions live here so they are applied consistently across the
NOAA processor, the merger, the daily aggregation, validation and the
PySpark ETL.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

# ---------------------------------------------------------------------------
# Paths
# ---------------------------------------------------------------------------
PROJECT_ROOT = Path(__file__).resolve().parents[1]

DATA_DIR = PROJECT_ROOT / "data"
RAW_DIR = DATA_DIR / "raw"
OPENAQ_RAW_DIR = RAW_DIR / "openaq"
NOAA_RAW_DIR = RAW_DIR / "noaa"

PROCESSED_DIR = DATA_DIR / "processed"
HOURLY_DIR = PROCESSED_DIR / "hourly"
DAILY_DIR = PROCESSED_DIR / "daily"
QUALITY_REPORT_DIR = DATA_DIR / "quality_reports"

LOG_DIR = PROJECT_ROOT / "logs"
DOCS_DIR = PROJECT_ROOT / "docs"
REFERENCE_DIR = DOCS_DIR / "references"

# Inputs
PM25_HOURLY_CSV = HOURLY_DIR / "pm25_historical_hourly.csv"
PM25_FLAGGED_CSV = HOURLY_DIR / "pm25_historical_quality_flagged.csv"
WEATHER_HOURLY_CSV = HOURLY_DIR / "noaa_weather_historical.csv"
WEATHER_HOURLY_PARQUET = HOURLY_DIR / "noaa_weather_historical.parquet"

# Final outputs
MERGED_HOURLY_CSV = HOURLY_DIR / "pm25_weather_historical.csv"
MERGED_HOURLY_PARQUET = HOURLY_DIR / "pm25_weather_historical.parquet"
DAILY_FEATURES_CSV = DAILY_DIR / "daily_features.csv"
DAILY_FEATURES_PARQUET = DAILY_DIR / "daily_features.parquet"
SPARK_DAILY_PARQUET = DAILY_DIR / "spark_daily_features.parquet"

# Reports
NOAA_REPORT_MD = QUALITY_REPORT_DIR / "noaa_weather_quality_report.md"
NOAA_EXCLUSIONS_CSV = QUALITY_REPORT_DIR / "noaa_excluded_values.csv"
NOAA_QC_COMBINATIONS_CSV = QUALITY_REPORT_DIR / "noaa_qc_source_combinations.csv"
NOAA_SUMMARY_JSON = QUALITY_REPORT_DIR / "noaa_processing_summary.json"
PM25_EXTRACTION_REPORT_MD = QUALITY_REPORT_DIR / "pm25_extraction_report.md"
PM25_EXTRACTION_SUMMARY_JSON = QUALITY_REPORT_DIR / "pm25_extraction_summary.json"
MERGE_REPORT_MD = QUALITY_REPORT_DIR / "merge_report.md"
MERGE_SUMMARY_JSON = QUALITY_REPORT_DIR / "merge_summary.json"
MERGE_UNMATCHED_CSV = QUALITY_REPORT_DIR / "unmatched_pm25_observations.csv"
PARQUET_VERIFICATION_MD = QUALITY_REPORT_DIR / "parquet_verification.md"
SPARK_COMPARISON_MD = QUALITY_REPORT_DIR / "spark_vs_pandas_comparison.md"
DATA_QUALITY_SUMMARY_MD = QUALITY_REPORT_DIR / "data_quality_summary.md"
MISSING_VALUES_CSV = QUALITY_REPORT_DIR / "missing_values.csv"
COVERAGE_BY_LOCATION_CSV = QUALITY_REPORT_DIR / "coverage_by_location.csv"
COVERAGE_BY_YEAR_CSV = QUALITY_REPORT_DIR / "coverage_by_year.csv"
COVERAGE_BY_VARIABLE_CSV = QUALITY_REPORT_DIR / "coverage_by_variable.csv"
DAILY_COMPLETENESS_CSV = QUALITY_REPORT_DIR / "daily_completeness_by_location.csv"
DAILY_COMPLETENESS_BY_DAY_CSV = QUALITY_REPORT_DIR / "daily_completeness_by_day.csv"
VALIDATION_RESULTS_JSON = QUALITY_REPORT_DIR / "validation_results.json"

# ---------------------------------------------------------------------------
# Air-quality locations (OpenAQ)
# ---------------------------------------------------------------------------
OPENAQ_LOCATIONS: dict[int, str] = {
    815: "South Valley",
    827: "Jefferson",
    2178: "Del Norte",
}
OPENAQ_PM25_PARAMETERS = frozenset({"pm25", "pm2.5"})
PM25_EXPECTED_UNITS = "µg/m³"

# Screening categories (not official sensor validity certifications).
PM25_SCREEN_HIGH = 35.0
PM25_SCREEN_EXTREME = 100.0

# ---------------------------------------------------------------------------
# NOAA GHCNh weather station
# ---------------------------------------------------------------------------
NOAA_STATION_ID = "USW00023050"
NOAA_STATION_NAME = "Albuquerque International Airport"
NOAA_YEARS = (2022, 2023, 2024)


def noaa_raw_file(year: int) -> Path:
    """Return the raw GHCNh PSV path for a given year."""
    return NOAA_RAW_DIR / f"GHCNh_{NOAA_STATION_ID}_{year}.psv"


# ---------------------------------------------------------------------------
# Timezone / temporal settings
# ---------------------------------------------------------------------------
LOCAL_TIMEZONE = "America/Denver"
DEFAULT_MERGE_TOLERANCE = "30min"
DEFAULT_MERGE_DIRECTION = "nearest"

# ---------------------------------------------------------------------------
# NOAA GHCNh variables and cleaning rules
# ---------------------------------------------------------------------------
# Source: NCEI GHCNh Documentation, Section IV Table 1 (units) and Section VI
# Table 3 (quality codes).  See docs/references/ghcnh_DOCUMENTATION.txt.
@dataclass(frozen=True)
class WeatherVariable:
    """Definition of one GHCNh weather variable and its cleaning rules."""

    source_column: str
    output_column: str
    unit: str
    physical_min: float
    physical_max: float
    # Numeric sentinel values that GHCNh/legacy sources may use for missing.
    # Blank strings are always treated as missing.
    sentinel_values: tuple[float, ...] = ()
    # Extra value-based invalidation (e.g. wind direction 999).
    invalid_values: tuple[float, ...] = ()

    def numeric_range_ok(self, value: float) -> bool:
        return self.physical_min <= value <= self.physical_max


WEATHER_VARIABLES: tuple[WeatherVariable, ...] = (
    WeatherVariable(
        "temperature", "temperature_c", "degC", -90.0, 60.0,
        sentinel_values=(9999.0, 99999.0, -9999.0, -999.9),
    ),
    WeatherVariable(
        "dew_point_temperature", "dew_point_c", "degC", -90.0, 60.0,
        sentinel_values=(9999.0, 99999.0, -9999.0, -999.9),
    ),
    WeatherVariable(
        "station_level_pressure", "station_pressure_hpa", "hPa", 500.0, 1100.0,
        sentinel_values=(99999.0, -9999.0, -999.9),
    ),
    WeatherVariable(
        "sea_level_pressure", "sea_level_pressure_hpa", "hPa", 870.0, 1085.0,
        sentinel_values=(99999.0, -9999.0, -999.9),
    ),
    WeatherVariable(
        "altimeter", "altimeter_hpa", "hPa", 870.0, 1085.0,
        sentinel_values=(99999.0, -9999.0, -999.9),
    ),
    WeatherVariable(
        "wind_speed", "wind_speed_ms", "m/s", 0.0, 120.0,
        sentinel_values=(9999.0, 999.0, -9999.0, -999.9),
    ),
    WeatherVariable(
        "wind_direction", "wind_direction_deg", "degrees", 0.0, 360.0,
        sentinel_values=(9999.0, -9999.0, -999.9),
        invalid_values=(999.0,),
    ),
)

WIND_VARIABLE_SOURCE = "wind_direction"

# GHCNh Table 3 quality codes vary by source code.  Only the source codes
# present in the Albuquerque files (223 and 343) are listed, plus the other
# source groups described in Table 3 so the rule is explicit and auditable.
#
# "accept"  : value passed quality control (or is a documented edited/
#             calculated value) and is retained.
# "reject"  : suspect / erroneous / removed; the value is set to missing.
# "blank"   : blank quality code.  Table 3 does not define a blank code for
#             these sources, so the value is retained but counted as
#             "blank_qc_retained" for transparency.
NCEI_LEGACY_SOURCES = frozenset({"313", "314", "315", "322", "335", "343", "344", "346"})
ICAO_LEGACY_SOURCES = frozenset({"220", "221", "222", "223", "347", "348"})

NCEI_LEGACY_ACCEPT = frozenset({"0", "1", "4", "5", "9", "A", "U", "P", "I", "M", "R"})
NCEI_LEGACY_REJECT = frozenset({"2", "3", "6", "7"})
ICAO_LEGACY_ACCEPT = frozenset({"0", "1", "4"})
ICAO_LEGACY_REJECT = frozenset({"2", "3", "5"})

FALLBACK_UNKNOWN_SOURCE_ACCEPT = frozenset({"0", "1", "4", "5", "9"})

QC_SOURCE_HELP = {
    "NCEI legacy group": "sources 313,314,315,322,335,343,344,346",
    "ICAO legacy group": "sources 220,221,222,223,347,348",
}

# GHCNh measurement codes for wind speed / wind direction (Table 2).
WIND_MEASUREMENT_CALM = "C"
WIND_MEASUREMENT_VARIABLE = "V"

# ---------------------------------------------------------------------------
# Output schemas (shared by pandas and Spark)
# ---------------------------------------------------------------------------
WEATHER_OUTPUT_COLUMNS = [
    "station_id",
    "station_name",
    "datetime_utc",
    "temperature_c",
    "dew_point_c",
    "station_pressure_hpa",
    "sea_level_pressure_hpa",
    "altimeter_hpa",
    "wind_speed_ms",
    "wind_direction_deg",
    "wind_direction_status",
    "wind_measurement_code",
]

PM25_OUTPUT_COLUMNS = [
    "location_id",
    "location",
    "datetime",
    "lat",
    "lon",
    "pm25",
    "pm25_units",
]

MERGED_OUTPUT_COLUMNS = [
    "location_id",
    "location",
    "datetime",
    "lat",
    "lon",
    "pm25",
    "pm25_units",
    "weather_datetime_utc",
    "weather_offset_minutes",
    "temperature_c",
    "dew_point_c",
    "station_pressure_hpa",
    "sea_level_pressure_hpa",
    "altimeter_hpa",
    "wind_speed_ms",
    "wind_direction_deg",
    "wind_direction_status",
    "wind_measurement_code",
]

DAILY_OUTPUT_COLUMNS = [
    "location_id",
    "location",
    "date",
    "pm25_mean",
    "pm25_max",
    "pm25_min",
    "pm25_std",
    "pm25_readings",
    "pm25_coverage_fraction",
    "temperature_mean",
    "temperature_readings",
    "dew_point_mean",
    "dew_point_readings",
    "station_pressure_mean",
    "station_pressure_readings",
    "sea_level_pressure_mean",
    "sea_level_pressure_readings",
    "wind_speed_mean",
    "wind_speed_readings",
    "wind_direction_mean_deg",
    "wind_direction_readings",
]
