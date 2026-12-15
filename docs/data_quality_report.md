# Week 2 Data Quality Report

**Project:** Predicting Next-Day PM2.5 Levels Using Air Quality and Weather Data  
**Generated from the actual historical run** (reproducible with
`python run_pipeline.py`)  
**Overall validation status: `WARN`** — 19 checks: **16 PASS, 3 WARN, 0 FAIL**  
The warnings reflect genuine sparsity/partial coverage in the source data rather
than failed pipeline checks; details are shown below and in the generated file
`data/quality_reports/data_quality_summary.md`.

---

## 1. Datasets at a glance

| Dataset | Rows | Columns | First timestamp/date (UTC unless noted) | Last timestamp/date |
|---|---:|---:|---|---|
| `pm25_hourly` — cleaned OpenAQ PM2.5 | 54,971 | 7 | 2022-01-01 08:00 UTC | 2025-01-01 07:00 UTC |
| `weather_historical` — cleaned NOAA GHCNh | 36,953 | 12 | 2022-01-01 00:00 UTC | 2024-12-31 23:52 UTC |
| `merged_hourly` — PM2.5 + nearest weather | 54,971 | 18 | 2022-01-01 08:00 UTC | 2025-01-01 07:00 UTC |
| `daily_features` — Pandas local daily features | 2,488 | 21 | 2022-01-01 (America/Denver local date) | 2025-01-01 (local) |
| `spark_daily_features` — PySpark copy | 2,488 | 21 | Same local dates | Same local dates |

---

## 2. PM2.5 extraction and screening

### 2.1 Extraction

| Item | Value |
|---|---:|
| OpenAQ archive files read | 2,587 (0 failed) |
| Raw rows read | 299,273 |
| Excluded: parameter other than PM2.5 | 244,302 |
| Excluded: non-target location | 0 |
| Excluded: unexpected units | 0 |
| Excluded: invalid timestamp | 0 |
| Excluded: invalid / missing value | 0 |
| Excluded: negative PM2.5 value | 0 |
| Excluded: duplicate `(location_id, datetime)` | 0 |
| Valid units observed | all `µg/m³` |
| **Valid PM2.5 records written** | **54,971** |

All PM2.5 timestamps are valid UTC; the minimum value is **0.0 µg/m³** and no
negative values were found. High and extreme values were preserved.

### 2.2 Records by location

| Location ID | Location | Records | Minimum (µg/m³) | Mean (µg/m³) | Maximum (µg/m³) |
|---:|---|---:|---:|---:|---:|
| 815 | South Valley | 18,082 | 0.0 | 8.15 | 300.8 |
| 827 | Jefferson | 18,673 | 0.0 | 7.06 | 111.9 |
| 2178 | Del Norte | 18,216 | 0.0 | 5.36 | 101.2 |

### 2.3 Records by local year (America/Denver)

| Local year | Records |
|---|---:|
| 2022 | 11,316 |
| 2023 | 19,030 |
| 2024 | 24,622 |
| 2025 | 3 |

The three 2025 records are PM2.5 readings at 00:00 local time on 2025-01-01
(07:00 UTC), one at each location. They come from UTC timestamps on 2025-01-01
because local New Year's Eve observations shift into the next UTC day; they
form a partial local day with no 2025 weather data.

### 2.4 Screening categories (descriptive only)

These flags are **screening categories, not official sensor-validity
certifications**. No high or extreme values were deleted.

| Location | Normal (≤35 µg/m³) | High (>35 to ≤100) | Extreme (>100) | Total |
|---|---:|---:|---:|---:|
| South Valley | 17,793 | 278 | 11 | 18,082 |
| Jefferson | 18,553 | 118 | 2 | 18,673 |
| Del Norte | 18,189 | 26 | 1 | 18,216 |
| **Total** | **54,535** | **422** | **14** | **54,971** |

---

## 3. NOAA GHCNh weather processing

### 3.1 Raw records and timestamps

| File | Year | Raw rows | Invalid timestamps | Duplicate timestamps | Valid rows |
|---|---:|---:|---:|---:|---:|
| `GHCNh_USW00023050_2022.psv` | 2022 | 12,345 | 0 | 0 | 12,345 |
| `GHCNh_USW00023050_2023.psv` | 2023 | 12,300 | 0 | 0 | 12,300 |
| `GHCNh_USW00023050_2024.psv` | 2024 | 12,308 | 0 | 0 | 12,308 |
| **Total** | | **36,953** | **0** | **0** | **36,953** |

### 3.2 Actual observation timing — not continuous hourly coverage

GHCNh reports are synoptic/hourly observations at irregular minutes. At this
station there are typically two reports close together (FM12 near `:00` and
FM15 near `:52`), giving roughly 32–34 observations per day:

| Year | Observations | Days with observations | Distinct hours | Observations/day median (min–max) | Most common intervals (min) | Max gap (min) |
|---|---:|---:|---:|---|---|---:|
| 2022 | 12,345 | 365 | 8,760 | 32 (30–60) | 60 (5,561); 8 (2,913); 52 (2,771) | 60 |
| 2023 | 12,300 | 365 | 8,760 | 32 (29–59) | 60 (5,612); 8 (2,888); 52 (2,742) | 60 |
| 2024 | 12,308 | 366 | 8,784 | 32 (28–71) | 60 (5,622); 8 (2,900); 52 (2,769) | 71 |
| **Overall** | **36,953** | all days | — | median interval **52 min**; p95 **60 min** | 1–65 min range | **65** |

Only **1** interval exceeds 60 minutes; there are **0** gaps longer than 6
hours. Distinct-hour coverage is listed for completeness but should not be read
as “one observation at every exact hour boundary”.

### 3.3 Per-variable quality summary

Source codes present are 343 (NCEI legacy) and 223 (ICAO legacy). Quality-code
rules were applied according to GHCNh Table 3 (source-dependent); blank values
were treated as not reported. See
`docs/data_pipeline_documentation.md` for full rules and uncertainty notes.

| Output column | Unit | Raw non-blank | Blank (not reported) | Valid | Excluded | Missing % of rows | Retained unverified |
|---|---|---:|---:|---:|---:|---:|---:|
| `temperature_c` | °C | 36,950 | 3 | 36,950 | 0 | 0.008 | 0 |
| `dew_point_c` | °C | 36,950 | 3 | 36,950 | 0 | 0.008 | 0 |
| `station_pressure_hpa` | hPa | 36,730 | 223 | 36,730 | 0 | 0.603 | 0 |
| `sea_level_pressure_hpa` | hPa | 34,867 | 2,086 | 34,867 | 0 | 5.645 | 0 |
| `altimeter_hpa` | hPa | 28,308 | 8,645 | 28,308 | 0 | 23.395 | 0 |
| `wind_speed_ms` | m/s | 36,916 | 37 | 36,915 | 1 | 0.103 | 0 |
| `wind_direction_deg` | degrees | 36,916 | 37 | 30,442 | 6,474 | 17.620 | 0 |

### 3.4 Exclusions and wind handling

| Exclusion reason | Records |
|---|---:|
| `invalid_wind_direction_999_not_a_bearing` | 6,474 |
| `qc_suspect` (wind speed) | 1 |
| **Total excluded values (set to missing)** | **6,475** |

No rows were removed for bad values; only invalid/duplicate timestamps would be
removed, and there were none. Sea-level pressure values of exactly `999.0 hPa`
were **retained** because they are legitimate measurements in a continuous
pressure trace with passing QC, not sentinels.

Wind-direction statuses:

| Status | Records | Meaning |
|---|---:|---|
| `valid` | 30,442 | Real compass bearing (0–360°) |
| `calm` | 4,728 | Measurement code `C`; wind speed kept (often 0 m/s) |
| `variable` | 1,327 | Measurement code `V`; direction missing |
| `missing` | 456 | No valid bearing, including `999` with code `N` |

Consistency checks: **0** weather values outside physical ranges; **0** rows
with dew point exceeding air temperature by more than 0.5 °C.

---

## 4. PM2.5 / weather merge

### 4.1 Method and results

- Method: nearest weather observation in UTC (`pandas.merge_asof`,
  direction `nearest`), tolerance **30 minutes** (configurable).
- Weather station: `USW00023050` Albuquerque International Airport, used as a
  shared nearby proxy for all three air-quality sites.
- No interpolation; matched weather timestamp and signed offset are stored on
  every matched row (`weather_offset_minutes = pm25 − weather`).

| Item | Records |
|---|---:|
| PM2.5 input records | 54,971 |
| Weather input observations | 36,953 |
| Merged output records | 54,971 |
| Matched PM2.5 observations | 54,950 (99.962%) |
| Unmatched PM2.5 observations | 21 (0.038%) |

Unmatched by location: South Valley **7**, Jefferson **7**, Del Norte **7**
(21 total). All unmatched rows are the final UTC hours of 2025-01-01, after the
last 2024 NOAA observation (2024-12-31 23:52 UTC); they remain in the merged
dataset with missing weather fields and are listed in
`data/quality_reports/unmatched_pm25_observations.csv`.

### 4.2 Time offsets

| Statistic | Minutes |
|---|---:|
| Signed minimum | −7 |
| Signed maximum | +8 |
| Signed mean | +5.31 |
| Signed median | +8 |
| Absolute p50 / p90 / p95 / p99 / max | 8 / 8 / 8 / 8 / **8** |
| Exact 0-minute matches | 18,002 |
| >0 to 5 minutes | 335 |
| >5 to 15 minutes | 36,613 |
| >15 to 30 minutes | 0 |
| >30 minutes | 0 |

### 4.3 Missing weather variables in the merged dataset

Missing values come from blank NOAA cells, excluded suspect values, invalid
wind directions (999/calm/variable), and the 21 unmatched rows. Nothing was
interpolated.

| Variable | Missing rows (all) | % of all rows | Missing among matched | % of matched |
|---|---:|---:|---:|---:|
| `temperature_c` | 24 | 0.044 | 3 | 0.005 |
| `dew_point_c` | 24 | 0.044 | 3 | 0.005 |
| `station_pressure_hpa` | 405 | 0.737 | 384 | 0.699 |
| `sea_level_pressure_hpa` | 505 | 0.919 | 484 | 0.881 |
| `altimeter_hpa` | 17,976 | 32.701 | 17,955 | 32.675 |
| `wind_speed_ms` | 60 | 0.109 | 39 | 0.071 |
| `wind_direction_deg` | 10,006 | 18.202 | 9,985 | 18.171 |

Wind-direction status among matched rows: valid 44,965; calm 7,302; variable
1,774; missing 909.

---

## 5. Daily features (America/Denver)

### 5.1 Records and coverage

- **2,488** daily location-date rows, 21 columns, local dates 2022-01-01 to
  2025-01-01.
- Every merged row belongs to exactly one daily row: sum of `pm25_readings` =
  54,971 = merged rows; 0 empty groups; `min ≤ mean ≤ max` holds everywhere.
- Daily coverage fraction: mean **0.9205**, median **1.0**, min **0.0417**
  (1/24); **1,635** location-days have a reading in every local hour,
  **2,269** have ≥75% coverage, and **144** have <50%.
- `pm25_std` missing on **86** days with only one reading (sample std is
  undefined for one value).
- Weather means missing on 3 days (the partial 2025-01-01 day, one row per
  location); `wind_direction_mean_deg` missing on 12 days because directions
  were calm/variable or absent.

### 5.2 Coverage by location (2022-01-01 to 2025-01-01 local span, 1,097 days)

| Location | Records | Days with data | Missing dates in span | Local hour-slot coverage | Full-coverage days | Mean daily coverage fraction |
|---|---:|---:|---:|---:|---:|---:|
| South Valley | 18,082 | 814 | 283 | 68.68% | 547 | 0.9255 |
| Jefferson | 18,673 | 855 | 242 | 70.92% | 528 | 0.9099 |
| Del Norte | 18,216 | 819 | 278 | 69.19% | 560 | 0.9266 |

“Local hour-slot coverage” is the percentage of local hour slots in the span
that contain at least one PM2.5 reading; it is not continuous hourly coverage.
The daily completeness tables add the same missing-date counts for the hourly
representations, which is why the overall validation summary totals 2,409
missing location-date entries across hourly/daily tables (803 per dataset).

### 5.3 PM2.5 coverage by local year

| Location | Year | Records | Days with data | Local hour slots | Day coverage % | Hour-slot coverage % |
|---|---|---:|---:|---:|---:|---:|
| South Valley | 2022 | 3,141 | 162 | 3,141 | 44.38 | 35.86 |
| South Valley | 2023 | 6,501 | 287 | 6,501 | 78.63 | 74.21 |
| South Valley | 2024 | 8,439 | 364 | 8,439 | 99.45 | 96.07 |
| South Valley | 2025 | 1 | 1 | 1 | 0.27 | 0.01 |
| Jefferson | 2022 | 4,383 | 215 | 4,383 | 58.90 | 50.03 |
| Jefferson | 2023 | 6,481 | 292 | 6,481 | 80.00 | 73.98 |
| Jefferson | 2024 | 7,808 | 347 | 7,808 | 94.81 | 88.89 |
| Jefferson | 2025 | 1 | 1 | 1 | 0.27 | 0.01 |
| Del Norte | 2022 | 3,792 | 190 | 3,792 | 52.05 | 43.29 |
| Del Norte | 2023 | 6,048 | 266 | 6,048 | 72.88 | 69.04 |
| Del Norte | 2024 | 8,375 | 362 | 8,375 | 98.91 | 95.34 |
| Del Norte | 2025 | 1 | 1 | 1 | 0.27 | 0.01 |

Weather station coverage (UTC year, actual observations): 2022 = 12,345
observations on 365 days; 2023 = 12,300 on 365 days; 2024 = 12,308 on 366 days.
Day coverage is 100% for all three years, but observations are irregular
synoptic reports (median interval 52 minutes), not a continuous hourly series.

### 5.4 Daylight-saving checks

| Local date | Location | PM2.5 readings | Coverage fraction | Expected local hours |
|---|---|---:|---:|---:|
| 2024-03-10 (spring forward) | South Valley | 22 | 0.956522 = 22/23 | 23 |
| 2024-03-10 (spring forward) | Jefferson | 22 | 0.956522 = 22/23 | 23 |
| 2024-03-10 (spring forward) | Del Norte | 22 | 0.956522 = 22/23 | 23 |
| 2024-11-03 (fall back) | South Valley | 24 | 0.96 = 24/25 | 25 |
| 2024-11-03 (fall back) | Del Norte | 25 | 1.0 = 25/25 | 25 |

The repeated 01:00 local hour on fall-back day is counted as two distinct hour
slots because slot counting uses UTC instants.

---

## 6. Validation checks (19 checks)

| Check | Status | Result |
|---|---|---|
| PM2.5 duplicate `(location_id, datetime)` records | PASS | 0 duplicates in 54,971 |
| Weather duplicate timestamps | PASS | 0 duplicates in 36,953 |
| Merged duplicate `(location_id, datetime)` records | PASS | 0 in 54,971 |
| Daily duplicate `(location_id, date)` records | PASS | 0 in 2,488 |
| Invalid timestamps / dates | PASS | all invalid counts 0; merge key/offset consistent |
| Negative PM2.5 measurements | PASS | minimum 0.0; 0 negatives |
| Unexpected PM2.5 units | PASS | only `µg/m³` |
| Invalid wind directions (999 or outside 0–360) | PASS | 0 out-of-range; status consistent with value |
| Invalid weather values (outside physical range) | PASS | 0 violations for all 7 variables |
| Dew point exceeds air temperature (>0.5 °C) | PASS | 0 rows among 36,950 with both |
| Unmatched PM2.5/weather observations | PASS | 21 of 54,971 (0.038%) |
| Matching tolerance respected | PASS | max abs offset 8.0 min vs tolerance 30 min |
| Missing local dates inside each location's span | **WARN** | 2,409 entries across hourly/daily tables (803 per dataset) |
| PM2.5 observation coverage by location | **WARN** | 68.7%–70.9% of local hour slots; 814–855 days of 1,097 with data |
| Daily aggregation completeness consistency | PASS | 2,488 groups; sum readings 54,971; 0 empty groups; ordering/count/coverage bounds valid |
| Daily PM2.5 temporal completeness | **WARN** | 1,635/2,488 days have every local hour; 219 days <75% coverage |
| PySpark daily output validation | PASS | 2,488 rows match Pandas keys; comparison report exists |
| CSV/Parquet verification report | PASS | `parquet_verification.md` exists; all 3 pairs passed |
| PM2.5 screening flags available | PASS | 54,971 flagged rows; normal 54,535 / high 422 / extreme 14 |

---

## 7. Storage and PySpark verification

### 7.1 CSV ↔ Parquet

| Dataset | CSV rows | Parquet rows | Columns | Status | Max numeric difference |
|---|---:|---:|---:|---|---:|
| `noaa_weather_historical` | 36,953 | 36,953 | 12 | PASSED | 0 |
| `pm25_weather_historical` | 54,971 | 54,971 | 18 | PASSED | 0 |
| `daily_features` | 2,488 | 2,488 | 21 | PASSED | 0 |

On-disk PyArrow schema types were verified (integer counts/IDs and floats,
strings, UTC timestamps, `date` type). Details are in
`data/quality_reports/parquet_verification.md`.

### 7.2 PySpark vs Pandas

- Spark run: `local[*]`, session timezone UTC, input validated schema from
  `pm25_weather_historical.parquet`, output written as a single Parquet part
  file to `data/processed/daily/spark_daily_features.parquet` and read back.
- Comparison: 2,488 Spark rows vs 2,488 Pandas rows; all 21 columns and null
  patterns match; maximum absolute numeric difference **3.41e-13** within
  `rtol=1e-9, atol=1e-9`. Result **PASSED**. Details in
  `data/quality_reports/spark_vs_pandas_comparison.md`.

---

## 8. Known limitations and quality caveats

1. **Sparse PM2.5 coverage** varies strongly by year: 2022 coverage is roughly
   36%–50% of local hour slots, 2023 roughly 69%–74%, and 2024 roughly
   89%–96%. 803 location-days in the 1,097-day span have no PM2.5 data at any
   location. Always use `pm25_readings` / `pm25_coverage_fraction` (and year/
   location context) when modelling.
2. **Shared airport weather proxy:** one station represents all three
   monitoring sites; spatial differences between the airport and each site are
   not captured.
3. **Irregular synoptic weather reports:** the station does not report at every
   exact hour boundary; weather matching therefore uses nearest observation
   within 30 minutes. Actual offset is at most 8 minutes here.
4. **Missing weather measurements:** altimeter is missing for 23.4% of weather
   rows and 32.7% of merged rows; wind direction is missing 18.2% of merged rows
   (mostly calm/variable or excluded 999). Missing values were not interpolated.
5. **Blank QC code uncertainty:** GHCNh Table 3 does not define blank QC codes
   for sources 223/343. The pipeline retains and flags them as unverified; in
   this dataset no blank-QC value survived because those records were
   wind-direction `999` values excluded as non-bearings.
6. **High/extreme PM2.5 retained:** 422 high and 14 extreme readings are valid
   observations for screening purposes and remain in the dataset; screening
   labels are not official sensor validity decisions.
7. **Partial local day 2025-01-01:** three local-midnight PM2.5 readings have no
   matching 2025 weather and form partial day rows with weather means null.
8. **Not continuously hourly:** neither dataset should be described as complete
   hourly coverage. Counts and coverage fractions are stored to make this
   explicit.
9. **Scope:** data engineering only; no ML model is complete or evaluated.

---

## 9. Report files produced

All generated reports live in `data/quality_reports/`:

- `data_quality_summary.md` — full generated validation report
- `validation_results.json` — machine-readable checks and dataset summary
- `missing_values.csv`
- `coverage_by_location.csv`
- `coverage_by_year.csv`
- `coverage_by_variable.csv`
- `daily_completeness_by_location.csv`
- `daily_completeness_by_day.csv`
- `noaa_weather_quality_report.md`, `noaa_excluded_values.csv`,
  `noaa_qc_source_combinations.csv`, `noaa_processing_summary.json`
- `pm25_extraction_report.md`, `pm25_extraction_summary.json`
- `merge_report.md`, `merge_summary.json`,
  `unmatched_pm25_observations.csv`
- `parquet_verification.md`
- `spark_vs_pandas_comparison.md`
