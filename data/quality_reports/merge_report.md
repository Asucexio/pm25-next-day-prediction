# Historical PM2.5 and NOAA Weather Merge Report

## Weather station role

- Weather station: `USW00023050` (Albuquerque International Airport).
- Shared nearby weather proxy for all three OpenAQ air-quality locations (Albuquerque International Airport, USW00023050).
- One shared weather series is merged onto all three air-quality locations; it is a nearby proxy, not a measurement at each monitoring site.

## Matching method

- Join: `pandas.merge_asof` on UTC timestamps.
- Direction: `nearest` (nearest weather observation in either direction).
- Tolerance: **30 minutes** (`0 days 00:30:00`), configurable via `--tolerance`.
- Interpolation: none (no weather values are invented or interpolated).
- The matched weather timestamp (`weather_datetime_utc`) and signed offset (`weather_offset_minutes`; positive = weather observation is earlier than PM2.5) are stored on every matched row.
- Unmatched PM2.5 observations are kept with missing weather fields and listed in `data/quality_reports/unmatched_pm25_observations.csv`.

## Record counts

| Item | Records |
|---|---:|
| PM2.5 input records | 54,971 |
| PM2.5 duplicates removed | 0 |
| Weather input observations | 36,953 |
| Weather duplicates removed | 0 |
| Merged output records | 54,971 |
| Matched PM2.5 observations | 54,950 |
| Unmatched PM2.5 observations | 21 (0.04%) |

## Per-location results

| Location ID | Location | PM2.5 records | Matched | Unmatched | Unmatched % |
|---:|---|---:|---:|---:|---:|
| 815 | South Valley | 18,082 | 18,075 | 7 | 0.04 |
| 827 | Jefferson | 18,673 | 18,666 | 7 | 0.04 |
| 2178 | Del Norte | 18,216 | 18,209 | 7 | 0.04 |

## Weather time offsets

| Statistic | Minutes |
|---|---:|
| Signed min | -7.00 |
| Signed max | 8.00 |
| Signed mean | 5.31 |
| Signed median | 8.00 |
| Absolute p50 | 8.00 |
| Absolute p90 | 8.00 |
| Absolute p95 | 8.00 |
| Absolute p99 | 8.00 |
| Absolute max | 8.00 |

Absolute offset distribution:

| Bucket | Records |
|---|---:|
| Exact 0 min | 18,002 |
| > 0 to 5 min | 335 |
| > 5 to 15 min | 36,613 |
| > 15 to 30 min | 0 |
| > 30 min | 0 |

## Missing weather variables after merge

| Variable | Missing (all rows) | % of all rows | Missing among matched | % of matched |
|---|---:|---:|---:|---:|
| `temperature_c` | 24 | 0.04 | 3 | 0.01 |
| `dew_point_c` | 24 | 0.04 | 3 | 0.01 |
| `station_pressure_hpa` | 405 | 0.74 | 384 | 0.70 |
| `sea_level_pressure_hpa` | 505 | 0.92 | 484 | 0.88 |
| `altimeter_hpa` | 17,976 | 32.70 | 17,955 | 32.67 |
| `wind_speed_ms` | 60 | 0.11 | 39 | 0.07 |
| `wind_direction_deg` | 10,006 | 18.20 | 9,985 | 18.17 |

Missing weather values arise from NOAA blank fields, excluded suspect values, and invalid wind directions (999 / calm / variable). No values were interpolated.

## Outputs

- `data/processed/hourly/pm25_weather_historical.csv`
- `data/processed/hourly/pm25_weather_historical.parquet`
- `data/quality_reports/merge_summary.json`
- `data/quality_reports/unmatched_pm25_observations.csv`
