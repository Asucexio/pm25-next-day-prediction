# CSV and Parquet Storage Verification

Each final historical output was written to CSV (UTF-8) and Parquet (PyArrow). The table below compares the data read back from both formats: row counts, column order, timestamps/dates, numeric values (rtol = 1e-9, atol = 1e-9, NaN-aware) and text values.

| Dataset | CSV rows | Parquet rows | Columns | Status | Max numeric difference |
|---|---:|---:|---:|---|---:|
| `noaa_weather_historical` | 36953 | 36953 | 12 | PASSED | 0 |
| `pm25_weather_historical` | 54971 | 54971 | 18 | PASSED | 0 |
| `daily_features` | 2488 | 2488 | 21 | PASSED | 0 |

All dataset pairs contain equivalent data.

Files verified:

- `data/processed/hourly/noaa_weather_historical.csv` <-> `data/processed/hourly/noaa_weather_historical.parquet`
- `data/processed/hourly/pm25_weather_historical.csv` <-> `data/processed/hourly/pm25_weather_historical.parquet`
- `data/processed/daily/daily_features.csv` <-> `data/processed/daily/daily_features.parquet`

## On-disk Parquet schema (PyArrow)

### `noaa_weather_historical`

| Column | PyArrow type |
|---|---|
| `station_id` | `large_string` |
| `station_name` | `large_string` |
| `datetime_utc` | `timestamp[us, tz=UTC]` |
| `temperature_c` | `double` |
| `dew_point_c` | `double` |
| `station_pressure_hpa` | `double` |
| `sea_level_pressure_hpa` | `double` |
| `altimeter_hpa` | `double` |
| `wind_speed_ms` | `double` |
| `wind_direction_deg` | `double` |
| `wind_direction_status` | `large_string` |
| `wind_measurement_code` | `large_string` |

### `pm25_weather_historical`

| Column | PyArrow type |
|---|---|
| `location_id` | `int64` |
| `location` | `large_string` |
| `datetime` | `timestamp[us, tz=UTC]` |
| `lat` | `double` |
| `lon` | `double` |
| `pm25` | `double` |
| `pm25_units` | `large_string` |
| `weather_datetime_utc` | `timestamp[us, tz=UTC]` |
| `weather_offset_minutes` | `double` |
| `temperature_c` | `double` |
| `dew_point_c` | `double` |
| `station_pressure_hpa` | `double` |
| `sea_level_pressure_hpa` | `double` |
| `altimeter_hpa` | `double` |
| `wind_speed_ms` | `double` |
| `wind_direction_deg` | `double` |
| `wind_direction_status` | `large_string` |
| `wind_measurement_code` | `large_string` |

### `daily_features`

| Column | PyArrow type |
|---|---|
| `location_id` | `int64` |
| `location` | `large_string` |
| `date` | `date32[day]` |
| `pm25_mean` | `double` |
| `pm25_max` | `double` |
| `pm25_min` | `double` |
| `pm25_std` | `double` |
| `pm25_readings` | `int64` |
| `pm25_coverage_fraction` | `double` |
| `temperature_mean` | `double` |
| `temperature_readings` | `int64` |
| `dew_point_mean` | `double` |
| `dew_point_readings` | `int64` |
| `station_pressure_mean` | `double` |
| `station_pressure_readings` | `int64` |
| `sea_level_pressure_mean` | `double` |
| `sea_level_pressure_readings` | `int64` |
| `wind_speed_mean` | `double` |
| `wind_speed_readings` | `int64` |
| `wind_direction_mean_deg` | `double` |
| `wind_direction_readings` | `int64` |
