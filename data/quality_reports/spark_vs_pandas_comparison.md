# PySpark vs Pandas Daily Aggregation Comparison

**Result: PASSED**

## Inputs and configuration

- Input (both engines): `data/processed/hourly/pm25_weather_historical.parquet`
- Pandas reference: `data/processed/daily/daily_features.csv` (computed by `src/features/daily_features.py`)
- Spark output: `data/processed/daily/spark_daily_features.parquet` (written as Parquet and read back before comparison)
- Spark master: `local[*]`; timezone conversion `UTC -> America/Denver` via `from_utc_timestamp`; session timezone UTC
- Numeric tolerance: `rtol=1e-09`, `atol=1e-09` (NaN-aware; null/non-null pattern must match exactly)

## Row counts and keys

| Item | Spark | Pandas |
|---|---:|---:|
| Daily records | 2,488 | 2,488 |

- Columns match expected schema/order: **True**
- `(location_id, date)` key sets match: **True**

## Maximum absolute numeric differences per column

| Column | Max abs difference |
|---|---:|
| `pm25_mean` | 7.11e-15 |
| `pm25_max` | 0 |
| `pm25_min` | 0 |
| `pm25_std` | 2.84e-14 |
| `pm25_readings` | 0 |
| `pm25_coverage_fraction` | 0 |
| `temperature_mean` | 1.07e-14 |
| `temperature_readings` | 0 |
| `dew_point_mean` | 7.11e-15 |
| `dew_point_readings` | 0 |
| `station_pressure_mean` | 3.41e-13 |
| `station_pressure_readings` | 0 |
| `sea_level_pressure_mean` | 3.41e-13 |
| `sea_level_pressure_readings` | 0 |
| `wind_speed_mean` | 3.55e-15 |
| `wind_speed_readings` | 0 |
| `wind_direction_mean_deg` | 2.84e-13 |
| `wind_direction_readings` | 0 |

All 2,488 daily records, all 21 columns, null patterns and numeric values agree within tolerance. The Spark job fails the pipeline if any mismatch occurs.

## Notes

- Wind direction is aggregated as a circular mean using the mean sine/cosine vector; if the resultant magnitude is below 1e-12 the mean is null.
- Spark `stddev` is the sample standard deviation and returns null for a single reading, matching Pandas `std` (ddof=1).
- Daily coverage uses the expected number of local hours per date (23/24/25 on DST transition days) and counts distinct UTC hour slots with a valid PM2.5 reading.
