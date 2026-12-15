# Week 2 Data Quality Report

**Overall validation status: `WARN`**

This report is generated automatically by `src/processing/validate_data.py`. Validation does not modify any dataset. Missing weather values, sparse PM2.5 coverage and DST-related partial days are expected characteristics of the source data and are reported as warnings rather than hidden.

## 1. Datasets, record counts and date ranges

| Dataset | Rows | Columns | First timestamp/date | Last timestamp/date |
|---|---:|---:|---|---|
| `pm25_hourly` | 54,971 | 7 | 2022-01-01T08:00:00+00:00 | 2025-01-01T07:00:00+00:00 |
| `weather_historical` | 36,953 | 12 | 2022-01-01T00:00:00+00:00 | 2024-12-31T23:52:00+00:00 |
| `merged_hourly` | 54,971 | 18 | 2022-01-01T08:00:00+00:00 | 2025-01-01T07:00:00+00:00 |
| `daily_features` | 2,488 | 21 | 2022-01-01 | 2025-01-01 |

- PySpark daily output: 2,488 rows, 21 columns.

## 2. Records processed and records excluded

### OpenAQ PM2.5 extraction

| Item | Records |
|---|---:|
| Archive files read | 2,587 (failed: 0) |
| Raw rows read | 299,273 |
| Excluded: parameter other than PM2.5 | 244,302 |
| Excluded: non-target location | 0 |
| Excluded: unexpected units | 0 |
| Excluded: invalid timestamp | 0 |
| Excluded: invalid/missing value | 0 |
| Excluded: negative value | 0 |
| Excluded: duplicate (location_id, datetime) | 0 |
| Valid PM2.5 records written | **54,971** |

### NOAA GHCNh weather processing

| Item | Records |
|---|---:|
| Raw GHCNh rows read | 36,953 |
| Rows removed: invalid timestamp | 0 |
| Rows removed: duplicate timestamp | 0 |
| Weather rows written | **36,953** |
| Variable values excluded (set to missing) | 6,475 |
| Values retained with unverified QC | 0 |

Exclusion reasons:

| Reason | Records |
|---|---:|
| `invalid_wind_direction_999_not_a_bearing` | 6,474 |
| `qc_suspect` | 1 |

Details: `data/quality_reports/noaa_weather_quality_report.md`, `noaa_excluded_values.csv`, `noaa_qc_source_combinations.csv`.

### PM2.5 / weather merge

- PM2.5 rows in: 54,971; weather observations in: 36,953; merged rows out: 54,971.
- Matched: 54,950; unmatched: 21 (0.038%). Matching: nearest within 0 days 00:30:00.
- Unmatched by location: South Valley: 7, Jefferson: 7, Del Norte: 7.
- Details: `data/quality_reports/merge_report.md`, `unmatched_pm25_observations.csv`.

Missing weather variables in the merged dataset:

| Variable | Missing rows | % of all rows | Missing among matched | % of matched |
|---|---:|---:|---:|---:|
| `temperature_c` | 24 | 0.044 | 3 | 0.005 |
| `dew_point_c` | 24 | 0.044 | 3 | 0.005 |
| `station_pressure_hpa` | 405 | 0.737 | 384 | 0.699 |
| `sea_level_pressure_hpa` | 505 | 0.919 | 484 | 0.881 |
| `altimeter_hpa` | 17,976 | 32.701 | 17,955 | 32.675 |
| `wind_speed_ms` | 60 | 0.109 | 39 | 0.071 |
| `wind_direction_deg` | 10,006 | 18.202 | 9,985 | 18.171 |

### Actual NOAA observation timing (not continuously hourly)

- GHCNh observations are synoptic/hourly reports at irregular minutes (mostly 60, 8 and 52 minute spacing at this station). The dataset is NOT continuous hourly coverage.
- Unique weather timestamps: 36,953; median interval 52 min; max gap 65 min; gaps > 60 min: 1.

## 3. Validation checks

| Check | Status | Details |
|---|---|---|
| PM2.5 duplicate (location_id, datetime) records | PASS | 0 duplicates in 54,971 PM2.5 records |
| Weather duplicate timestamps | PASS | 0 duplicate timestamps in 36,953 weather observations |
| Merged duplicate (location_id, datetime) records | PASS | 0 duplicates in 54,971 merged rows |
| Daily duplicate (location_id, date) records | PASS | 0 duplicates in 2,488 daily rows |
| Invalid timestamps / dates | PASS | pm25=0, weather=0, merged_datetime=0, merged_weather_key_offset_mismatch=0, daily_date=0 |
| Negative PM2.5 measurements | PASS | minimum=0.000 ug/m3; negatives={'pm25_hourly': 0, 'merged_hourly': 0, 'daily_min': 0} |
| Unexpected PM2.5 units | PASS | units in PM2.5 dataset: ['µg/m³']; expected ['µg/m³'] |
| Invalid wind directions (999 or outside 0-360) | PASS | weather_out_of_range=0, merged_out_of_range=0, status_consistent=True, status_counts={'valid': 30442, 'calm': 4728, 'variable': 1327, 'missing': 456} |
| Invalid weather values (outside physical range) | PASS | out_of_range={'temperature_c': 0, 'dew_point_c': 0, 'station_pressure_hpa': 0, 'sea_level_pressure_hpa': 0, 'altimeter_hpa': 0, 'wind_speed_ms': 0, 'wind_direction_deg': 0} |
| Dew point exceeds air temperature (> 0.5 C) | PASS | 0 rows among 36,950 with both values |
| Unmatched PM2.5/weather observations | PASS | 21 of 54,971 rows (0.038%) have no weather observation within tolerance; see unmatched_pm25_observations.csv |
| Matching tolerance respected | PASS | tolerance=0 days 00:30:00, max absolute offset=8.0 minutes, offset>0 means weather earlier |
| Missing local dates inside each location's observation span | WARN | 2,409 missing location-dates across hourly/daily tables; PM2.5 coverage is sparse in places and must not be described as complete hourly coverage |
| PM2.5 observation coverage by location | WARN | South Valley: 18,082 records, 68.7% of local hour slots, 814/1097 days with data; Jefferson: 18,673 records, 70.9% of local hour slots, 855/1097 days with data; Del Norte: 18,216 records, 69.2% of local hour slots, 819/1097 days with data |
| Daily aggregation completeness consistency | PASS | daily_rows=2488 vs unique(location, local_date) groups=2488; sum(pm25_readings)=54971 vs merged rows=54971; empty_groups=0; min<=mean<=max violations=0; weather_readings>pm25_readings rows=0; coverage out of [0,1]=0 |
| Daily PM2.5 temporal completeness | WARN | 1,635 of 2,488 location-days have a reading in every local hour; 219 location-days have < 75% local-hour coverage; daily rows preserve the reading counts via pm25_readings and pm25_coverage_fraction |
| PySpark daily output validation | PASS | rows=2488 vs pandas daily rows=2488; key_sets_match=True; comparison_report_exists=True |
| CSV/Parquet verification report | PASS | data/quality_reports/parquet_verification.md exists |
| PM2.5 screening flags available | PASS | flagged rows=54971 vs pm25 rows=54971; categories={'normal': 54535, 'high': 422, 'extreme': 14} |

## 4. Missing values

Full table (every dataset/column): `data/quality_reports/missing_values.csv`. Columns with any missing values are listed below:

| Dataset | Column | Missing | Total rows | Missing % |
|---|---|---:|---:|---:|
| `weather_historical` | `temperature_c` | 3 | 36,953 | 0.008 |
| `weather_historical` | `dew_point_c` | 3 | 36,953 | 0.008 |
| `weather_historical` | `station_pressure_hpa` | 223 | 36,953 | 0.604 |
| `weather_historical` | `sea_level_pressure_hpa` | 2,086 | 36,953 | 5.645 |
| `weather_historical` | `altimeter_hpa` | 8,645 | 36,953 | 23.395 |
| `weather_historical` | `wind_speed_ms` | 38 | 36,953 | 0.103 |
| `weather_historical` | `wind_direction_deg` | 6,511 | 36,953 | 17.620 |
| `weather_historical` | `wind_measurement_code` | 37 | 36,953 | 0.100 |
| `merged_hourly` | `weather_datetime_utc` | 21 | 54,971 | 0.038 |
| `merged_hourly` | `weather_offset_minutes` | 21 | 54,971 | 0.038 |
| `merged_hourly` | `temperature_c` | 24 | 54,971 | 0.044 |
| `merged_hourly` | `dew_point_c` | 24 | 54,971 | 0.044 |
| `merged_hourly` | `station_pressure_hpa` | 405 | 54,971 | 0.737 |
| `merged_hourly` | `sea_level_pressure_hpa` | 505 | 54,971 | 0.919 |
| `merged_hourly` | `altimeter_hpa` | 17,976 | 54,971 | 32.701 |
| `merged_hourly` | `wind_speed_ms` | 60 | 54,971 | 0.109 |
| `merged_hourly` | `wind_direction_deg` | 10,006 | 54,971 | 18.202 |
| `merged_hourly` | `wind_direction_status` | 21 | 54,971 | 0.038 |
| `merged_hourly` | `wind_measurement_code` | 59 | 54,971 | 0.107 |
| `daily_features` | `pm25_std` | 86 | 2,488 | 3.457 |
| `daily_features` | `temperature_mean` | 3 | 2,488 | 0.121 |
| `daily_features` | `dew_point_mean` | 3 | 2,488 | 0.121 |
| `daily_features` | `station_pressure_mean` | 3 | 2,488 | 0.121 |
| `daily_features` | `sea_level_pressure_mean` | 3 | 2,488 | 0.121 |
| `daily_features` | `wind_speed_mean` | 3 | 2,488 | 0.121 |
| `daily_features` | `wind_direction_mean_deg` | 12 | 2,488 | 0.482 |

## 5. PM2.5 screening categories

Source: `data/processed/hourly/pm25_historical_quality_flagged.csv` (54,971 rows). These are screening categories, **not** official sensor validity certifications; high and extreme values are preserved.

| Location | Normal (<=35) | High (>35 to <=100) | Extreme (>100) |
|---|---:|---:|---:|
| Del Norte | 18,189 | 26 | 1 |
| Jefferson | 18,553 | 118 | 2 |
| South Valley | 17,793 | 278 | 11 |

Totals: normal=54,535, high=422, extreme=14.

## 6. Observation coverage by location

Coverage is expressed against local calendar hours/dates. PM2.5 records come from OpenAQ sensor archives that are sparse in places; 'slot coverage' is the percentage of local hour slots with at least one reading. This is **not** complete hourly coverage.

| dataset | location_id | location | records | first_local_date | last_local_date | days_in_span | days_with_data | missing_dates_in_span | expected_hour_slots | distinct_hour_slots | slot_coverage_percent | full_coverage_days | days_coverage_ge_75 | days_below_50_percent | mean_daily_coverage_fraction |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| pm25_hourly | 815 | South Valley | 18082 | 2022-01-01 | 2025-01-01 | 1097 | 814 | 283 | 26328.00 | 18082 | 68.68 | 547 | 749 | 46 | 0.93 |
| pm25_hourly | 827 | Jefferson | 18673 | 2022-01-01 | 2025-01-01 | 1097 | 855 | 242 | 26328.00 | 18673 | 70.92 | 528 | 769 | 57 | 0.91 |
| pm25_hourly | 2178 | Del Norte | 18216 | 2022-01-01 | 2025-01-01 | 1097 | 819 | 278 | 26328.00 | 18216 | 69.19 | 560 | 751 | 41 | 0.93 |
| merged_hourly | 815 | South Valley | 18082 | 2022-01-01 | 2025-01-01 | 1097 | 814 | 283 | 26328.00 | 18082 | 68.68 | 547 | 749 | 46 | 0.93 |
| merged_hourly | 827 | Jefferson | 18673 | 2022-01-01 | 2025-01-01 | 1097 | 855 | 242 | 26328.00 | 18673 | 70.92 | 528 | 769 | 57 | 0.91 |
| merged_hourly | 2178 | Del Norte | 18216 | 2022-01-01 | 2025-01-01 | 1097 | 819 | 278 | 26328.00 | 18216 | 69.19 | 560 | 751 | 41 | 0.93 |

Weather observation coverage (shared station USW00023050, UTC):

| Year | Raw rows | Valid rows | Days with obs | Day coverage % | Distinct hours | Hour coverage % | Obs/day median | Max gap (min) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 2022 | 12,345 | 12,345 | 365 | 100.00 | 8,760 | 100.00 | 32.0 | 60.0 |
| 2023 | 12,300 | 12,300 | 365 | 100.00 | 8,760 | 100.00 | 32.0 | 65.0 |
| 2024 | 12,308 | 12,308 | 366 | 100.00 | 8,784 | 100.00 | 32.0 | 60.0 |

The station reports multiple synoptic observations per hour (mostly at :52 and :00), so the number of observations per day is about 32 rather than 24; distinct-hour coverage does not mean an observation was recorded at every exact hour boundary.

## 7. Coverage by year

Full table: `data/quality_reports/coverage_by_year.csv`.

| dataset | location_id | location | year | year_basis | records | distinct_dates | distinct_hour_slots | expected_days | expected_hours | day_coverage_percent | hour_coverage_percent |
|---|---|---|---|---|---|---|---|---|---|---|---|
| daily_features | 815 | South Valley | 2022 | America/Denver local year | 162 | 162 |  | 365 | 8760 | 44.38 |  |
| daily_features | 815 | South Valley | 2023 | America/Denver local year | 287 | 287 |  | 365 | 8760 | 78.63 |  |
| daily_features | 815 | South Valley | 2024 | America/Denver local year | 364 | 364 |  | 366 | 8784 | 99.45 |  |
| daily_features | 815 | South Valley | 2025 | America/Denver local year | 1 | 1 |  | 365 | 8760 | 0.27 |  |
| daily_features | 827 | Jefferson | 2022 | America/Denver local year | 215 | 215 |  | 365 | 8760 | 58.90 |  |
| daily_features | 827 | Jefferson | 2023 | America/Denver local year | 292 | 292 |  | 365 | 8760 | 80.00 |  |
| daily_features | 827 | Jefferson | 2024 | America/Denver local year | 347 | 347 |  | 366 | 8784 | 94.81 |  |
| daily_features | 827 | Jefferson | 2025 | America/Denver local year | 1 | 1 |  | 365 | 8760 | 0.27 |  |
| daily_features | 2178 | Del Norte | 2022 | America/Denver local year | 190 | 190 |  | 365 | 8760 | 52.05 |  |
| daily_features | 2178 | Del Norte | 2023 | America/Denver local year | 266 | 266 |  | 365 | 8760 | 72.88 |  |
| daily_features | 2178 | Del Norte | 2024 | America/Denver local year | 362 | 362 |  | 366 | 8784 | 98.91 |  |
| daily_features | 2178 | Del Norte | 2025 | America/Denver local year | 1 | 1 |  | 365 | 8760 | 0.27 |  |
| merged_hourly | 815 | South Valley | 2022 | America/Denver local year | 3141 | 162 | 3141 | 365 | 8760 | 44.38 | 35.86 |
| merged_hourly | 815 | South Valley | 2023 | America/Denver local year | 6501 | 287 | 6501 | 365 | 8760 | 78.63 | 74.21 |
| merged_hourly | 815 | South Valley | 2024 | America/Denver local year | 8439 | 364 | 8439 | 366 | 8784 | 99.45 | 96.07 |
| merged_hourly | 815 | South Valley | 2025 | America/Denver local year | 1 | 1 | 1 | 365 | 8760 | 0.27 | 0.01 |
| merged_hourly | 827 | Jefferson | 2022 | America/Denver local year | 4383 | 215 | 4383 | 365 | 8760 | 58.90 | 50.03 |
| merged_hourly | 827 | Jefferson | 2023 | America/Denver local year | 6481 | 292 | 6481 | 365 | 8760 | 80.00 | 73.98 |
| merged_hourly | 827 | Jefferson | 2024 | America/Denver local year | 7808 | 347 | 7808 | 366 | 8784 | 94.81 | 88.89 |
| merged_hourly | 827 | Jefferson | 2025 | America/Denver local year | 1 | 1 | 1 | 365 | 8760 | 0.27 | 0.01 |
| merged_hourly | 2178 | Del Norte | 2022 | America/Denver local year | 3792 | 190 | 3792 | 365 | 8760 | 52.05 | 43.29 |
| merged_hourly | 2178 | Del Norte | 2023 | America/Denver local year | 6048 | 266 | 6048 | 365 | 8760 | 72.88 | 69.04 |
| merged_hourly | 2178 | Del Norte | 2024 | America/Denver local year | 8375 | 362 | 8375 | 366 | 8784 | 98.91 | 95.34 |
| merged_hourly | 2178 | Del Norte | 2025 | America/Denver local year | 1 | 1 | 1 | 365 | 8760 | 0.27 | 0.01 |
| pm25_hourly | 815 | South Valley | 2022 | America/Denver local year | 3141 | 162 | 3141 | 365 | 8760 | 44.38 | 35.86 |
| pm25_hourly | 815 | South Valley | 2023 | America/Denver local year | 6501 | 287 | 6501 | 365 | 8760 | 78.63 | 74.21 |
| pm25_hourly | 815 | South Valley | 2024 | America/Denver local year | 8439 | 364 | 8439 | 366 | 8784 | 99.45 | 96.07 |
| pm25_hourly | 815 | South Valley | 2025 | America/Denver local year | 1 | 1 | 1 | 365 | 8760 | 0.27 | 0.01 |
| pm25_hourly | 827 | Jefferson | 2022 | America/Denver local year | 4383 | 215 | 4383 | 365 | 8760 | 58.90 | 50.03 |
| pm25_hourly | 827 | Jefferson | 2023 | America/Denver local year | 6481 | 292 | 6481 | 365 | 8760 | 80.00 | 73.98 |
| pm25_hourly | 827 | Jefferson | 2024 | America/Denver local year | 7808 | 347 | 7808 | 366 | 8784 | 94.81 | 88.89 |
| pm25_hourly | 827 | Jefferson | 2025 | America/Denver local year | 1 | 1 | 1 | 365 | 8760 | 0.27 | 0.01 |
| pm25_hourly | 2178 | Del Norte | 2022 | America/Denver local year | 3792 | 190 | 3792 | 365 | 8760 | 52.05 | 43.29 |
| pm25_hourly | 2178 | Del Norte | 2023 | America/Denver local year | 6048 | 266 | 6048 | 365 | 8760 | 72.88 | 69.04 |
| pm25_hourly | 2178 | Del Norte | 2024 | America/Denver local year | 8375 | 362 | 8375 | 366 | 8784 | 98.91 | 95.34 |
| pm25_hourly | 2178 | Del Norte | 2025 | America/Denver local year | 1 | 1 | 1 | 365 | 8760 | 0.27 | 0.01 |
| weather_historical |  | USW00023050 | 2022 | UTC year | 12345 | 365 | 8760 | 365 | 8760 | 100.00 | 100.00 |
| weather_historical |  | USW00023050 | 2023 | UTC year | 12300 | 365 | 8760 | 365 | 8760 | 100.00 | 100.00 |
| weather_historical |  | USW00023050 | 2024 | UTC year | 12308 | 366 | 8784 | 366 | 8784 | 100.00 | 100.00 |

## 8. Coverage by variable

Full table (all columns, units, min/max): `data/quality_reports/coverage_by_variable.csv`.

| dataset | variable | expected_unit | rows | non_null_count | missing_count | non_null_percent | min | max |
|---|---|---|---|---|---|---|---|---|
| pm25_hourly | pm25 | µg/m³ | 54971 | 54971 | 0 | 100.00 | 0.00 | 300.80 |
| weather_historical | temperature_c | degC | 36953 | 36950 | 3 | 99.99 | -12.20 | 38.90 |
| weather_historical | dew_point_c | degC | 36953 | 36950 | 3 | 99.99 | -30.00 | 18.30 |
| weather_historical | station_pressure_hpa | hPa | 36953 | 36730 | 223 | 99.40 | 815.70 | 854.50 |
| weather_historical | sea_level_pressure_hpa | hPa | 36953 | 34867 | 2086 | 94.36 | 989.00 | 1041.30 |
| weather_historical | altimeter_hpa | hPa | 36953 | 28308 | 8645 | 76.61 | 992.90 | 1037.90 |
| weather_historical | wind_speed_ms | m/s | 36953 | 36915 | 38 | 99.90 | 0.00 | 23.70 |
| weather_historical | wind_direction_deg | degrees | 36953 | 30442 | 6511 | 82.38 | 10.00 | 360.00 |
| merged_hourly | pm25 | µg/m³ | 54971 | 54971 | 0 | 100.00 | 0.00 | 300.80 |
| merged_hourly | temperature_c | degC | 54971 | 54947 | 24 | 99.96 | -10.00 | 38.90 |
| merged_hourly | dew_point_c | degC | 54971 | 54947 | 24 | 99.96 | -30.00 | 18.30 |
| merged_hourly | station_pressure_hpa | hPa | 54971 | 54566 | 405 | 99.26 | 815.70 | 854.50 |
| merged_hourly | sea_level_pressure_hpa | hPa | 54971 | 54466 | 505 | 99.08 | 989.00 | 1039.00 |
| merged_hourly | altimeter_hpa | hPa | 54971 | 36995 | 17976 | 67.30 | 992.90 | 1037.90 |
| merged_hourly | wind_speed_ms | m/s | 54971 | 54911 | 60 | 99.89 | 0.00 | 21.10 |
| merged_hourly | wind_direction_deg | degrees | 54971 | 44965 | 10006 | 81.80 | 10.00 | 360.00 |

Daily feature coverage:

| variable | expected_unit | rows | non_null_count | missing_count | non_null_percent | min | max |
|---|---|---|---|---|---|---|---|
| pm25_mean | µg/m³ | 2488 | 2488 | 0 | 100.00 | 0.00 | 49.18 |
| pm25_std | µg/m³ | 2488 | 2402 | 86 | 96.54 | 0.00 | 83.85 |
| pm25_readings | count | 2488 | 2488 | 0 | 100.00 | 1.00 | 25.00 |
| pm25_coverage_fraction | fraction of local hours with a reading (0-1) | 2488 | 2488 | 0 | 100.00 | 0.04 | 1.00 |
| temperature_mean | degC | 2488 | 2485 | 3 | 99.88 | -8.30 | 36.00 |
| temperature_readings | count | 2488 | 2488 | 0 | 100.00 | 0.00 | 25.00 |
| dew_point_mean | degC | 2488 | 2485 | 3 | 99.88 | -20.07 | 15.64 |
| dew_point_readings | count | 2488 | 2488 | 0 | 100.00 | 0.00 | 25.00 |
| station_pressure_mean | hPa | 2488 | 2485 | 3 | 99.88 | 821.72 | 851.95 |
| station_pressure_readings | count | 2488 | 2488 | 0 | 100.00 | 0.00 | 25.00 |
| sea_level_pressure_mean | hPa | 2488 | 2485 | 3 | 99.88 | 995.75 | 1035.65 |
| sea_level_pressure_readings | count | 2488 | 2488 | 0 | 100.00 | 0.00 | 25.00 |
| wind_speed_mean | m/s | 2488 | 2485 | 3 | 99.88 | 0.00 | 15.65 |
| wind_speed_readings | count | 2488 | 2488 | 0 | 100.00 | 0.00 | 25.00 |
| wind_direction_mean_deg | degrees (circular mean) | 2488 | 2476 | 12 | 99.52 | 0.00 | 359.85 |
| wind_direction_readings | count | 2488 | 2488 | 0 | 100.00 | 0.00 | 24.00 |

## 9. Daily aggregation completeness

Per-location summary (`daily_completeness_by_location.csv`):

| location_id | location | daily_records | first_date | last_date | expected_days_in_span | missing_dates_in_span | total_pm25_readings | full_pm25_coverage_days | days_coverage_ge_75 | days_coverage_lt_50 | mean_pm25_coverage_fraction | median_pm25_coverage_fraction | days_with_any_weather_variable_missing | days_with_zero_wind_direction |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 815 | South Valley | 814 | 2022-01-01 | 2025-01-01 | 1097 | 283 | 18082 | 547 | 749 | 46 | 0.93 | 1.00 | 4 | 4 |
| 827 | Jefferson | 855 | 2022-01-01 | 2025-01-01 | 1097 | 242 | 18673 | 528 | 769 | 57 | 0.91 | 1.00 | 4 | 4 |
| 2178 | Del Norte | 819 | 2022-01-01 | 2025-01-01 | 1097 | 278 | 18216 | 560 | 751 | 41 | 0.93 | 1.00 | 4 | 4 |

Per-day detail (2,488 rows): `data/quality_reports/daily_completeness_by_day.csv`.

- Daily rows: 2,488; location-days with a reading in every local hour: 1,635; mean coverage: 0.921; median coverage: 1.000.
- Location-days with < 50% local-hour coverage: 144; days with a single reading (`pm25_std` is NaN): 86.
- Location-days where at least one weather variable has zero valid matched readings: 12.

## 10. Unmatched PM2.5 observations

- Total unmatched: 21 (0.038% of merged rows).
- By location: South Valley: 7, Jefferson: 7, Del Norte: 7.
- All unmatched PM2.5 rows occur after the end of the 2024 GHCNh file (2025-01-01 UTC, local 2024-12-31 evening) and have no weather observation within the configured tolerance. They are preserved with missing weather fields and listed in `data/quality_reports/unmatched_pm25_observations.csv`.

## 11. Known limitations and data coverage issues

- **Sparse PM2.5 coverage:** the three OpenAQ locations do not cover every hour of 2022-2024; coverage differs by location and is much lower in 2022 than 2024 (see coverage-by-year table). Daily features therefore include `pm25_readings` and `pm25_coverage_fraction`.
- **Shared weather proxy:** the NOAA station is Albuquerque International Airport and is used as a nearby proxy for all three air-quality locations; weather conditions at a monitoring site may differ.
- **Not continuously hourly weather:** GHCNh observations are synoptic reports at irregular minutes; the dataset has ~32 observations/day at mostly :52 and :00, with median interval 52 min.
- **Missing weather variables:** altimeter is absent for about a third of merged rows; wind direction is missing when NOAA reports calm/variable wind (999) or when QC/values were excluded. No interpolation was applied.
- **PM2.5 screening categories** (normal/high/extreme) are descriptive thresholds, not official sensor-validity certifications. High/extreme observations are retained.
- **Partial local day on 2025-01-01:** a few UTC 2025-01-01 observations convert to local 2025-01-01 (00:00 local) and form a partial day with no 2025 weather data; these rows are kept and flagged through reading counts and coverage fractions.
- **Daylight saving time:** local dates use `America/Denver`; DST transition days have 23 or 25 hours, and coverage fractions use the correct expected hour count.
- **Week 2 scope:** this is the data-engineering phase. No machine-learning model is trained or evaluated here.

## 12. Report files

- `data/quality_reports/noaa_weather_quality_report.md`
- `data/quality_reports/pm25_extraction_report.md`
- `data/quality_reports/merge_report.md`
- `data/quality_reports/parquet_verification.md`
- `data/quality_reports/spark_vs_pandas_comparison.md`
- `data/quality_reports/data_quality_summary.md`
- `data/quality_reports/missing_values.csv`
- `data/quality_reports/coverage_by_location.csv`
- `data/quality_reports/coverage_by_year.csv`
- `data/quality_reports/coverage_by_variable.csv`
- `data/quality_reports/daily_completeness_by_location.csv`
- `data/quality_reports/daily_completeness_by_day.csv`
- `data/quality_reports/noaa_excluded_values.csv`
- `data/quality_reports/noaa_qc_source_combinations.csv`
- `data/quality_reports/unmatched_pm25_observations.csv`
- `data/quality_reports/validation_results.json`
