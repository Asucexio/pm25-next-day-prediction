# NOAA GHCNh Historical Weather Quality Report

- Station: `USW00023050` (ALBUQUERQUE INTL AP)
- Output rows: **36,953**
- Raw rows read: 36,953
- Rule source: NCEI GHCNh Documentation, Section IV Table 1 (units) and Section VI Table 3 (quality codes vary by source). Reference copy: `docs/references/ghcnh_DOCUMENTATION.pdf`.

## Important coverage note

GHCNh observations are synoptic/hourly reports recorded at irregular minutes (mostly 60, 8 and 52 minute spacing at this station). **This dataset is not continuous hourly coverage.** Coverage figures below describe actual observation timestamps.

## Input files, records and actual temporal coverage

| File | Year | Raw rows | Invalid timestamps | Duplicate timestamps | Valid rows | Days with obs | Day coverage % | Distinct hours | Hour coverage % | Obs/day median | Max gap (min) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `GHCNh_USW00023050_2022.psv` | 2022 | 12,345 | 0 | 0 | 12,345 | 365 | 100.00 | 8,760 | 100.00 | 32.0 | 60.0 |
| `GHCNh_USW00023050_2023.psv` | 2023 | 12,300 | 0 | 0 | 12,300 | 365 | 100.00 | 8,760 | 100.00 | 32.0 | 65.0 |
| `GHCNh_USW00023050_2024.psv` | 2024 | 12,308 | 0 | 0 | 12,308 | 366 | 100.00 | 8,784 | 100.00 | 32.0 | 60.0 |

### Overall observation intervals

- Observations: 36,953; first: `2022-01-01T00:00:00+00:00`; last: `2024-12-31T23:52:00+00:00`
- Interval minutes: min 1.00, median 52.00, p95 60.00, max 65.00
- Gaps > 60 min: 1; > 6 h: 0; > 24 h: 0

Most common intervals (minutes):

| Interval (min) | Count |
|---:|---:|
| 60.0 | 16,795 |
| 8.0 | 8,703 |
| 52.0 | 8,282 |
| 2.0 | 277 |
| 7.0 | 154 |
| 10.0 | 104 |

## Cleaning rules applied

1. **Timestamps** are parsed from the GHCNh `DATE` column (UTC, ISO 8601).
2. **Blank cells** in GHCNh mean the variable was not reported -> missing (`NaN`), not an error.
3. **Quality codes are evaluated per source code** using Table 3 of the GHCNh documentation:
   - Legacy NCEI sources (313, 314, 315, 322, 335, **343**, 344, 346): accepted 0, 1, 4, 5, 9, A, U, P, I, M, R; rejected 2, 3, 6, 7 (suspect/erroneous).
   - Legacy ICAO sources (220, 221, 222, **223**, 347, 348): accepted 0, 1, 4; rejected 2, 3, 5 (suspect/erroneous/removed).
   - Blank quality codes are not defined for these sources in Table 3. Reported values with a blank code are retained and counted as *unverified* (`retained_unverified`).
   - Unknown source codes are retained and flagged for review because QC meanings are source-dependent.
4. **Documented missing-value sentinels** (e.g. 9999/99999/-9999) are treated as missing; none were present for this station except the wind-direction sentinel below.
5. **Wind direction 999** is not a valid compass bearing. It occurs at this station with measurement codes C (calm), V (variable) and some N reports. The direction value is set to missing; the corresponding wind speed (including 0 m/s for calm) is preserved. A `wind_direction_status` column records `valid`, `calm`, `variable` or `missing`.
6. **Physical range checks** (broad guard rails, not official QC): temperature/dew point -90..60 °C; station pressure 500..1100 hPa; sea-level pressure and altimeter 870..1085 hPa; wind speed 0..120 m/s; wind direction 0..360 degrees.
7. Values of exactly 999.0 hPa for sea-level pressure were **not** filtered: inspection showed they are legitimate measurements embedded in a continuous pressure trace with passing QC.
8. Suspect/invalid values are set to missing individually; rows are preserved. Only rows with invalid or duplicate timestamps are removed.

## Per-variable summary

| Output column | Unit | Raw non-blank | Blank (not reported) | Valid | Excluded | Missing % of output | Unverified retained |
|---|---|---:|---:|---:|---:|---:|---:|
| `temperature_c` | degC | 36,950 | 3 | 36,950 | 0 | 0.01 | 0 |
| `dew_point_c` | degC | 36,950 | 3 | 36,950 | 0 | 0.01 | 0 |
| `station_pressure_hpa` | hPa | 36,730 | 223 | 36,730 | 0 | 0.60 | 0 |
| `sea_level_pressure_hpa` | hPa | 34,867 | 2,086 | 34,867 | 0 | 5.64 | 0 |
| `altimeter_hpa` | hPa | 28,308 | 8,645 | 28,308 | 0 | 23.39 | 0 |
| `wind_speed_ms` | m/s | 36,916 | 37 | 36,915 | 1 | 0.10 | 0 |
| `wind_direction_deg` | degrees | 36,916 | 37 | 30,442 | 6,474 | 17.62 | 0 |

## Exclusions by reason

| Reason | Records |
|---|---:|
| `invalid_wind_direction_999_not_a_bearing` | 6,474 |
| `qc_suspect` | 1 |

Total variable values excluded (set to missing): **6,475**. Excluded rows (invalid/duplicate timestamps): 0.

### Excluded values per variable

| Output column | Excluded values | Reasons |
|---|---:|---|
| `temperature_c` | 0 | - |
| `dew_point_c` | 0 | - |
| `station_pressure_hpa` | 0 | - |
| `sea_level_pressure_hpa` | 0 | - |
| `altimeter_hpa` | 0 | - |
| `wind_speed_ms` | 1 | `qc_suspect`: 1 |
| `wind_direction_deg` | 6,474 | `invalid_wind_direction_999_not_a_bearing`: 6,474 |

## Quality-code / source-code combinations

Each row is read as `source_code` + `quality_code` + decision. Full machine-readable table: `data/quality_reports/noaa_qc_source_combinations.csv`.

### temperature

| Source code | Quality code | Decision | Reason | Records |
|---|---|---|---|---:|
| 343 | 5 | accepted | `qc_passed` | 27,989 |
| 223 | 1 | accepted | `qc_passed` | 8,862 |
| 343 | A | accepted | `qc_passed` | 92 |
| 223 | 4 | accepted | `qc_passed` | 7 |

### dew_point_temperature

| Source code | Quality code | Decision | Reason | Records |
|---|---|---|---|---:|
| 343 | 5 | accepted | `qc_passed` | 27,997 |
| 223 | 1 | accepted | `qc_passed` | 8,862 |
| 343 | A | accepted | `qc_passed` | 84 |
| 223 | 4 | accepted | `qc_passed` | 7 |

### station_level_pressure

| Source code | Quality code | Decision | Reason | Records |
|---|---|---|---|---:|
| 343 | 4 | accepted | `qc_passed` | 28,085 |
| 223 | 1 | accepted | `qc_passed` | 8,645 |

### sea_level_pressure

| Source code | Quality code | Decision | Reason | Records |
|---|---|---|---|---:|
| 343 | 5 | accepted | `qc_passed` | 26,064 |
| 223 | 1 | accepted | `qc_passed` | 8,803 |

### altimeter

| Source code | Quality code | Decision | Reason | Records |
|---|---|---|---|---:|
| 343 | 4 | accepted | `qc_passed` | 28,085 |
| 223 | 1 | accepted | `qc_passed` | 217 |
| 223 | 4 | accepted | `qc_passed` | 6 |

### wind_speed

| Source code | Quality code | Decision | Reason | Records |
|---|---|---|---|---:|
| 343 | 5 | accepted | `qc_passed` | 28,014 |
| 223 | 1 | accepted | `qc_passed` | 8,864 |
| 343 | A | accepted | `qc_passed` | 30 |
| 343 | P | accepted | `qc_passed` | 4 |
| 343 | U | accepted | `qc_passed` | 2 |
| 223 | 2 | rejected_quality | `qc_suspect` | 1 |
| 223 | 4 | accepted | `qc_passed` | 1 |

### wind_direction

| Source code | Quality code | Decision | Reason | Records |
|---|---|---|---|---:|
| 343 | 5 | accepted | `qc_passed` | 23,214 |
| 223 | 1 | accepted | `qc_passed` | 7,228 |
| 343 | 9 | rejected_value | `invalid_wind_direction_999_not_a_bearing` | 4,835 |
| 223 | (blank) | rejected_value | `invalid_wind_direction_999_not_a_bearing` | 1,638 |
| 343 | U | rejected_value | `invalid_wind_direction_999_not_a_bearing` | 1 |

## Wind direction status

| Status | Records |
|---|---:|
| `valid` | 30,442 |
| `calm` | 4,728 |
| `variable` | 1,327 |
| `missing` | 456 |

## Consistency check

- Rows with dew point exceeding air temperature by more than 0.5 °C: **0** (reported, not removed; supersaturation can occur in raw observations).

## Output files

- `data/processed/hourly/noaa_weather_historical.csv`
- `data/processed/hourly/noaa_weather_historical.parquet`
- `data/quality_reports/noaa_excluded_values.csv` (every excluded value and reason)
- `data/quality_reports/noaa_qc_source_combinations.csv`
- `data/quality_reports/noaa_processing_summary.json`
