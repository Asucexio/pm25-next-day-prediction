# Data Pipeline Documentation — Week 2

**Project:** Predicting Next-Day PM2.5 Levels Using Air Quality and Weather Data  
**Phase documented:** Week 2 — historical data engineering (no machine-learning model yet)  
**Local timezone for daily features:** `America/Denver` (Mountain Time, DST-aware)  
**Storage formats:** UTF-8 CSV and typed PyArrow Parquet

This document explains what the historical pipeline does, why each cleaning or
matching rule was chosen, and where each output and report is written. All
commands assume the project virtual environment is available and you are running
from the project root.

---

## 1. Data sources

### 1.1 Air quality — OpenAQ PM2.5

Three Albuquerque monitoring locations were selected during Week 1. Historical
archive files were downloaded to `data/raw/openaq/` as
`location-<id>-<year>.csv.gz` (2,587 files).

| OpenAQ location ID | Location name | Valid PM2.5 records |
|---:|---|---:|
| 815 | South Valley | 18,082 |
| 827 | Jefferson | 18,673 |
| 2178 | Del Norte | 18,216 |
| | **Total** | **54,971** |

Each archive contains multiple parameters (for example PM2.5 and other
pollutants). The historical extractor keeps only target locations, PM2.5
parameters and valid `µg/m³` values, and converts timestamps to UTC. High and
extreme PM2.5 values are real observations and are **never deleted**; they only
receive descriptive screening labels.

### 1.2 Weather — NOAA GHCNh

The weather source is GHCNh station **`USW00023050` — Albuquerque International
Airport**:

- `data/raw/noaa/GHCNh_USW00023050_2022.psv` (12,345 rows)
- `data/raw/noaa/GHCNh_USW00023050_2023.psv` (12,300 rows)
- `data/raw/noaa/GHCNh_USW00023050_2024.psv` (12,308 rows)
- **Total raw rows:** 36,953

The raw files are pipe-delimited (`|`) and contain 329 columns: metadata
(`STATION`, `Station_name`, `DATE`) plus blocks of six columns per variable
(`value`, `_Measurement_Code`, `_Quality_Code`, `_Report_Type`, `_Source_Code`,
`_Source_Station_ID`).

The variables used are:

| Raw GHCNh column | Output column | Unit |
|---|---|---|
| `temperature` | `temperature_c` | °C |
| `dew_point_temperature` | `dew_point_c` | °C |
| `station_level_pressure` | `station_pressure_hpa` | hPa |
| `sea_level_pressure` | `sea_level_pressure_hpa` | hPa |
| `altimeter` | `altimeter_hpa` | hPa |
| `wind_speed` | `wind_speed_ms` | m/s |
| `wind_direction` | `wind_direction_deg` | degrees (compass bearing) |

Units and measurement/quality-code meanings were checked against the official
NCEI **GHCNh Documentation** (reference copy saved to
`docs/references/ghcnh_DOCUMENTATION.pdf` and `.txt`):

- Section IV, Table 1 — variable units
- Section V, Table 2 — measurement codes (`C` = calm, `V` = variable, etc.)
- Section VI, Table 3 — quality codes, which **vary by source code**

### 1.3 Time handling

All joins and intermediate timestamps use UTC. Raw PM2.5 timestamps include
local offsets in ISO 8601 strings and are converted to UTC. NOAA `DATE` values
are UTC. Local calendar dates and local hours are created only during daily
aggregation (and in coverage/reporting checks) by converting UTC to
`America/Denver`. This avoids ambiguity and handles daylight-saving transitions
(23-hour spring-forward days and 25-hour fall-back days).

---

## 2. Pipeline architecture

```text
raw OpenAQ archives ──► pm25_historical.py ──► pm25_historical_hourly.csv
                                                     │
raw NOAA PSV files ───► noaa_historical.py ──► noaa_weather_historical.csv/.parquet
                                                     │
                        pm25_screening.py ──► pm25_historical_quality_flagged.csv
                                                     │
                          merge_historical.py ◄──────┘
                                   │
                                   ▼
                     pm25_weather_historical.csv/.parquet
                                   │
                ┌──────────────────┴──────────────────┐
                ▼                                     ▼
     daily_features.py (Pandas)            spark_historical_etl.py (PySpark)
                │                                     │
                ▼                                     ▼
     daily_features.csv/.parquet          spark_daily_features.parquet
                │                                     │
                └──────────────► verify_parquet_outputs.py
                                   spark vs Pandas comparison
                                          │
                                          ▼
                                  validate_data.py ──► data/quality_reports/
```

### 2.1 Code modules

| Module | Role |
|---|---|
| `src/config.py` | Central configuration: project-relative paths, locations, station, timezone, merge defaults, NOAA QC policy sets, physical ranges, screening thresholds, output schemas, report paths |
| `src/logging_config.py` | Console + UTF-8 file logging (`logs/pipeline.log`) |
| `src/storage.py` | CSV/Parquet writers with automatic parent-directory creation; CSV↔Parquet equivalence checks; verification Markdown report |
| `src/utils.py` | JSON helpers converting NumPy scalars to built-in Python types |
| `src/processing/noaa_historical.py` | Task A: read/clean NOAA GHCNh PSV files, apply source-dependent QC, write outputs and NOAA reports |
| `src/processing/pm25_historical.py` | Extract and validate historical PM2.5 from OpenAQ archives; write extraction report |
| `src/processing/pm25_screening.py` | Add `quality_flag` screening categories; preserve all values |
| `src/processing/merge_historical.py` | Task B: nearest-time PM2.5/weather merge with configurable tolerance |
| `src/features/daily_features.py` | Task C: America/Denver daily aggregation with counts, circular wind mean and coverage |
| `src/processing/validate_data.py` | Task D: full data-quality validation and reports |
| `src/processing/verify_parquet_outputs.py` | Task D/E: CSV/Parquet equivalence and typed-schema verification |
| `src/processing/spark_historical_etl.py` | Task F: Spark daily aggregation + output read-back validation + Pandas comparison |
| `run_pipeline.py` | Task H: orchestrates all stages (`all` or `--stage`) |
| `tests/` | Task G: pytest suite using small synthetic data |

Every module uses `pathlib`, type hints, docstrings and the `logging` module
instead of print statements (the existing POC scripts were left unchanged). All
paths are derived from `PROJECT_ROOT`, so no machine-specific absolute path is
hardcoded in the source code. Errors are propagated so a failed step cannot
silently produce partial outputs.

---

## 3. Stage A — NOAA GHCNh historical processing

**Script:** `src/processing/noaa_historical.py`  
**Run:** `python -m src.processing.noaa_historical`

### 3.1 Reading raw files

Raw columns are read as strings (`dtype=str`, `keep_default_na=False`) so blank
cells remain distinct from the literal text `"NaN"`. Missing required columns
raise an error naming the file and missing columns. Raw files are read-only.

### 3.2 Timestamp and duplicate handling

1. `DATE` is parsed as UTC ISO 8601 (`format="ISO8601"`, invalid values coerced
   and counted). Invalid timestamps are removed and recorded as exclusions.
2. Rows are sorted by UTC timestamp. Duplicate timestamps (within a file or
   across files) keep the first row and remove the rest, recording each removal.
3. For the actual 2022–2024 files, **0 invalid timestamps** and **0 duplicate
   timestamps** were found, so **36,953 output rows** were written.

### 3.3 Blank cells and missing-value sentinels

- **Blank value cell** means the variable was not reported at that timestamp.
  It becomes `NaN` and is not treated as an error or exclusion.
- Documented/legacy missing sentinels (for example `9999`, `99999`, `-9999`,
  `-999.9`, and `999` for wind speed) are treated as missing and logged as
  `missing_value_sentinel`.
- Every non-blank value is parsed numerically; non-numeric text is set to
  missing and logged (`non_numeric_value`).

### 3.4 Source-dependent quality-code policy (GHCNh Table 3)

Quality-code meanings depend on the source code, so the same letter/number can
mean different things for different source groups. The sources actually present
in the Albuquerque files are **343** (NCEI legacy) and **223** (ICAO legacy).

| Source group | Source codes | Accepted QC codes | Rejected QC codes | Rationale |
|---|---|---|---|---|
| Legacy NCEI | 313, 314, 315, 322, 335, **343**, 344, 346 | `0,1,4,5,9,A,U,P,I,M,R` | `2,3,6,7` | Passed/good/calculated/edited/quality-controlled values accepted; suspect/erroneous rejected per Table 3 |
| Legacy ICAO | 220, 221, 222, **223**, 347, 348 | `0,1,4` | `2,3,5` | Not checked/good/calculated accepted; suspect/erroneous/removed rejected per Table 3 |
| Blank QC code | any | retained, flagged `blank_qc_retained` | — | Table 3 does not define a blank code for these sources; value is kept as *unverified* rather than silently accepted or rejected |
| Unknown source | any other | retained, flagged `unknown_source_retained` | — | QC meaning cannot be interpreted when source group is unknown; kept and flagged for review |

**Documented uncertainty:** Table 3 does not define blank quality codes for
source 223/343. Retaining such values (instead of blindly rejecting them) keeps
valid measurements, while the flag and report make the uncertainty visible. In
this dataset the blank-QC records occurred on wind-direction `999` values,
which were excluded by the non-bearing rule described below; the final count of
retained-unverified values is therefore 0. The rule remains implemented and
tested for other datasets.

Every combination of variable, source code, quality code and decision is
summarised in `data/quality_reports/noaa_qc_source_combinations.csv`, and every
excluded value is written to `noaa_excluded_values.csv` with its reason.

### 3.5 Wind direction `999`, calm/variable wind and measurement codes

In GHCNh, wind direction `999` is **not** a compass bearing. It commonly occurs
with measurement code:

- `C` = calm
- `V` = variable
- `N` = normal, but some `N` records still carry `999`

Rule applied:

- Set `wind_direction_deg` to `NaN` for `999` (logged as
  `invalid_wind_direction_999_not_a_bearing`; 6,474 records in this dataset).
- Preserve the paired `wind_speed_ms` value (including `0` m/s for calm winds).
- Record `wind_direction_status` as one of:
  - `valid` — direction is a real bearing (0–360),
  - `calm` — measurement code `C`,
  - `variable` — measurement code `V`,
  - `missing` — no valid bearing and another/no measurement code.
- Preserve the raw measurement code in `wind_measurement_code` (blank codes are
  stored as null so CSV and Parquet preserve identical missing semantics).

This avoids both mistakes: treating `999°` as a direction, and discarding the
wind-speed observation when the direction is calm/variable.

### 3.6 Physical range checks and special cases

Broad guard-rail ranges are applied after QC checking:

| Variable | Accepted range |
|---|---|
| Temperature, dew point | -90 to 60 °C |
| Station pressure | 500 to 1100 hPa |
| Sea-level pressure, altimeter | 870 to 1085 hPa |
| Wind speed | 0 to 120 m/s |
| Wind direction | 0 to 360 degrees |

Values outside these ranges are set to missing and counted as
`out_of_physical_range`. These are sanity guard rails, not official QC flags.

**Sea-level pressure `999.0 hPa` is not a sentinel.** Inspection found `999.0`
embedded in a continuous pressure trace with passing QC (for example around
`998.7`/`999.7`), so values of exactly `999.0` are retained. General sentinels
such as `99999` are still removed.

Suspect or invalid individual values are set to missing; **rows are preserved**
except for invalid or duplicate timestamps.

### 3.7 NOAA results and observation timing

Actual run results:

- Raw rows read: **36,953**; output rows: **36,953**; invalid/duplicate timestamp
  rows removed: **0**.
- Variable values excluded: **6,475** (6,474 invalid `999` wind directions and
  1 suspect quality code on wind speed).
- Physical-range violations after cleaning: **0**.
- Dew point exceeding temperature by more than 0.5 °C: **0** rows.
- Wind-direction statuses: valid **30,442**; calm **4,728**; variable **1,327**;
  missing **456**.
- Valid values by variable: temperature **36,950** (3 blank); dew point
  **36,950** (3 blank); station pressure **36,730** (223 blank); sea-level
  pressure **34,867** (2,086 blank); altimeter **28,308** (8,645 blank);
  wind speed **36,915** (37 blank, 1 excluded); wind direction **30,442**
  (37 blank, 6,474 excluded).

**Important coverage note:** GHCNh observations are synoptic/hourly reports
recorded at irregular minutes, not a continuous hourly time series. In 2022–2024
the station produced about **32–34 observations per day** (median 32;
min 28, max 71 in 2024). Overall interval statistics: min 1 minute, median 52
minutes, p90/p95/p99 = 60 minutes, max gap 65 minutes; only 1 interval exceeds
60 minutes; no gaps exceed 6 hours. Most common intervals are **60, 8 and 52
minutes** (FM12 reports at :00 combined with FM15 reports around :52). Reports
therefore describe actual observation timestamps and never claim continuous
hourly weather coverage.

Outputs:

- `data/processed/hourly/noaa_weather_historical.csv`
- `data/processed/hourly/noaa_weather_historical.parquet`
- `data/quality_reports/noaa_weather_quality_report.md`
- `data/quality_reports/noaa_excluded_values.csv`
- `data/quality_reports/noaa_qc_source_combinations.csv`
- `data/quality_reports/noaa_processing_summary.json`

---

## 4. Stage A/support — OpenAQ PM2.5 extraction and screening

**Scripts:** `src/processing/pm25_historical.py`, `src/processing/pm25_screening.py`

### 4.1 Extraction rules

- Read every `data/raw/openaq/location-*.csv.gz` archive (2,587 files).
- Keep only target locations 815, 827, 2178.
- Keep only parameters `pm25` / `pm2.5`.
- Require units normalized to `µg/m³`; unexpected units are excluded and counted.
- Parse timestamps to UTC; exclude invalid timestamps.
- Parse numeric values; exclude missing/non-numeric and negative values.
- Remove duplicate `(location_id, datetime)` rows (keep first) and count them.
- Preserve high/extreme values (maximum observed: South Valley 300.8 µg/m³,
  Jefferson 111.9 µg/m³, Del Norte 101.2 µg/m³).

Actual run: 2,587 files read, 0 failures, 299,273 raw rows read, 244,302 rows
for other parameters excluded, 54,971 valid PM2.5 records written, 0 negative
values, 0 unexpected units, 0 invalid timestamps/values, 0 duplicates.

### 4.2 Screening categories

`pm25_screening.py` adds a `quality_flag` column using centralized thresholds
from `src/config.py`:

| Category | Rule |
|---|---|
| `normal` | PM2.5 ≤ 35 µg/m³ |
| `high` | 35 < PM2.5 ≤ 100 µg/m³ |
| `extreme` | PM2.5 > 100 µg/m³ |

All 54,971 rows and values are preserved. Categories are descriptive screening
labels, **not** official sensor-validity certifications. Result: normal 54,535;
high 422; extreme 14.

Output: `data/processed/hourly/pm25_historical_quality_flagged.csv`. The
extraction report and JSON summary are written to
`data/quality_reports/pm25_extraction_report.md` and
`pm25_extraction_summary.json`.

---

## 5. Stage B — Merging PM2.5 with weather

**Script:** `src/processing/merge_historical.py`

### 5.1 Matching strategy

- **Shared weather proxy:** station `USW00023050` (Albuquerque International
  Airport) is used as a nearby weather proxy for all three air-quality sites.
  This is documented as a proxy, not a measurement at each site.
- **Join key:** UTC timestamps.
- **Method:** `pandas.merge_asof(..., direction="nearest", tolerance=30min)`.
  Nearest matching is scientifically more reasonable than backward-only matching
  because NOAA observations occur at irregular minutes (mostly :52 and :00),
  whereas OpenAQ PM2.5 is mostly on the hour. Exact matching would discard most
  PM2.5 rows.
- **Configurable tolerance:** default `30min`, overridable on the CLI with
  `--tolerance` (any pandas Timedelta string) and direction with `--direction`
  (`nearest`, `backward`, `forward`). Tolerance must be positive.
- **Audit columns:** every matched row stores `weather_datetime_utc` and
  `weather_offset_minutes = pm25_datetime − weather_datetime` (positive means
  the weather observation is earlier than the PM2.5 observation).
- **No interpolation:** missing weather variables stay missing. Unmatched PM2.5
  observations stay in the merged dataset with null weather fields and are also
  written separately to `unmatched_pm25_observations.csv`.
- Both inputs are validated: missing required columns raise an error; invalid
  timestamps are dropped with a warning; duplicate `(location_id, datetime)` or
  weather timestamps are de-duplicated and counted.

### 5.2 Actual merge result

- Inputs: 54,971 PM2.5 rows and 36,953 weather observations (0 duplicates in
  either input in the final processed files).
- Merged output: **54,971 rows**, 18 columns.
- Matched: **54,950** (99.962%); unmatched: **21** (0.038%, 7 per location).
- All 21 unmatched rows are the final UTC hours of 2025-01-01, after the NOAA
  file ends at 2024-12-31 23:52 UTC; they are kept with missing weather fields.
- Absolute offsets: max **8 minutes**; median 8 min; 18,002 exact matches (0
  min), 335 within >0–5 min, 36,613 within >5–15 min, none >15 min; signed
  range −7 to +8 minutes.
- Missing weather variables after merge (all rows / among matched):
  - temperature: 24 (0.044%) / 3 (0.005%)
  - dew point: 24 / 3
  - station pressure: 405 (0.737%) / 384 (0.699%)
  - sea-level pressure: 505 (0.919%) / 484 (0.881%)
  - altimeter: 17,976 (32.701%) / 17,955 (32.675%)
  - wind speed: 60 (0.109%) / 39 (0.071%)
  - wind direction: 10,006 (18.202%) / 9,985 (18.171%)

Outputs:

- `data/processed/hourly/pm25_weather_historical.csv`
- `data/processed/hourly/pm25_weather_historical.parquet`
- `data/quality_reports/merge_report.md`
- `data/quality_reports/merge_summary.json`
- `data/quality_reports/unmatched_pm25_observations.csv`

---

## 6. Stage C — Daily feature aggregation (America/Denver)

**Script:** `src/features/daily_features.py`

### 6.1 Grouping and timezone

1. Parse UTC `datetime`; convert to `America/Denver` using
   `tz_convert("America/Denver")`.
2. Take the **local calendar date after conversion** and group by
   `(location_id, location, date)`.
3. Remove groups with zero valid PM2.5 readings rather than emitting misleading
   empty statistics.

### 6.2 Daily features and units

| Column | Definition | Unit / notes |
|---|---|---|
| `pm25_mean`, `pm25_max`, `pm25_min` | Mean / max / min of valid PM2.5 readings | µg/m³ |
| `pm25_std` | Sample standard deviation (ddof=1); null if only 1 reading | µg/m³ |
| `pm25_readings` | Number of valid PM2.5 observations in the local day | count |
| `pm25_coverage_fraction` | Distinct UTC hour slots with a valid PM2.5 reading ÷ expected local hours in that date | fraction 0–1 |
| `temperature_mean`, `dew_point_mean` | Mean of valid matched weather values | °C |
| `station_pressure_mean`, `sea_level_pressure_mean` | Mean of valid matched weather values | hPa |
| `wind_speed_mean` | Mean of valid wind speed | m/s |
| `wind_direction_mean_deg` | Circular mean of valid wind directions | degrees, [0, 360) |
| `*_readings` for each weather variable | Number of valid observations used in the mean | count |

### 6.3 Circular mean wind direction

Arithmetic averaging is wrong for compass directions across north (the mean of
350° and 10° is 0°, not 180°). The pipeline computes:

- `sin_mean = mean(sin(radians(direction)))`
- `cos_mean = mean(cos(radians(direction)))`
- magnitude `m = sqrt(sin_mean² + cos_mean²)`
- mean direction `= degrees(atan2(sin_mean, cos_mean)) mod 360`, normalized to
  `[0, 360)` (values within `1e-12` of 360 are normalized to 0).
- If no valid directions exist or the vectors cancel out (`m < 1e-12`), the mean
  is `NaN`; the count `wind_direction_readings` still tells how many valid
  directions were available.

### 6.4 Coverage and DST handling

- The expected number of local hours for a calendar date is DST-aware: **23**
  hours on spring-forward day (for example 2024-03-10), **25** hours on
  fall-back day (for example 2024-11-03), **24** otherwise.
- Distinct hours are counted using the UTC hour slot of each valid PM2.5 reading.
  This correctly treats the two 01:00 local readings on a fall-back day as two
  distinct slots rather than one.

### 6.5 Actual daily results

- **2,488 daily records** across 3 locations, 21 columns, local dates
  2022-01-01 → 2025-01-01.
- Days per location: South Valley 814; Jefferson 855; Del Norte 819.
- Daily coverage fraction: mean **0.9205**, median **1.0**, minimum 0.0417
  (1/24). **1,635** location-days have a reading in every local hour; **2,269**
  have ≥75% coverage; **144** have <50%.
- `pm25_std` is null on **86** location-days with a single reading.
- Weather means on the partial local day 2025-01-01 are null because no weather
  observations match those readings.
- `wind_direction_mean_deg` is null on 12 location-days (all calm/variable or no
  valid direction).

Outputs: `data/processed/daily/daily_features.csv` and
`daily_features.parquet`.

---

## 7. Stage D/E — Validation and storage verification

**Scripts:** `src/processing/validate_data.py`,
`src/processing/verify_parquet_outputs.py`, helpers in `src/storage.py`

### 7.1 Data-quality validation

Validation reads the processed CSV outputs (read-only) and runs 19 checks
covering:

- missing values for every column of every dataset;
- duplicate records and timestamps;
- invalid timestamps/dates and merge key/offset consistency;
- negative PM2.5 values and unexpected PM2.5 units;
- invalid wind directions (`999` or outside 0–360) and consistency between
  `wind_direction_deg` and `wind_direction_status`;
- weather physical-range violations and dew-point > temperature consistency;
- unmatched PM2.5 observations and merge tolerance compliance;
- missing local dates inside each location's span;
- observation coverage by location, by year, and by variable with units;
- daily aggregation completeness consistency (row counts, sum of readings,
  `min ≤ mean ≤ max`, weather counts, coverage bounds);
- daily temporal completeness and single-reading days;
- PySpark output key/row validation and presence of the comparison report;
- CSV↔Parquet verification report presence;
- PM2.5 screening flag coverage.

Statuses are `PASS`, `WARN` or `FAIL`. A `WARN` indicates expected data
limitations that a user should know about (sparse PM2.5 coverage, missing local
dates, partial daily completeness), not a pipeline bug. The overall status of
the actual run is **WARN** with **16 PASS, 3 WARN, 0 FAIL**.

Report files written to `data/quality_reports/`:

| File | Contents |
|---|---|
| `data_quality_summary.md` | Main readable 12-section quality report |
| `validation_results.json` | Machine-readable checks, dataset counts, screening summary |
| `missing_values.csv` | Missing count and % for every dataset column |
| `coverage_by_location.csv` | Hour-slot/daily coverage per location for PM2.5, merged and daily datasets |
| `coverage_by_year.csv` | Coverage by location and year (plus weather UTC-year coverage) |
| `coverage_by_variable.csv` | Non-null counts, missing counts, expected units and min/max per variable |
| `daily_completeness_by_location.csv` | Daily completeness summary per location |
| `daily_completeness_by_day.csv` | Per-day coverage and reading counts (2,488 rows) |
| `noaa_weather_quality_report.md`, `noaa_excluded_values.csv`, `noaa_qc_source_combinations.csv`, `noaa_processing_summary.json` | NOAA cleaning audit |
| `pm25_extraction_report.md`, `pm25_extraction_summary.json` | PM2.5 extraction audit |
| `merge_report.md`, `merge_summary.json`, `unmatched_pm25_observations.csv` | Merge audit |
| `parquet_verification.md` | CSV/Parquet comparison and on-disk PyArrow schema types |
| `spark_vs_pandas_comparison.md` | Spark/Pandas comparison |

### 7.2 CSV/Parquet storage verification

Each final output is written twice from the same DataFrame, with parent
directories automatically created:

1. UTF-8 CSV (`write_csv`)
2. PyArrow Parquet (`write_parquet`, `engine="pyarrow"`, `index=False`)

`verify_parquet_outputs.py` reads both files back and checks:

- identical row counts and column order;
- timestamp values (UTC) and date values;
- numeric values with NaN-aware tolerance `rtol=1e-9`, `atol=1e-9`;
- text values and null semantics;
- on-disk PyArrow schema types: numeric columns float/integer, count columns
  integer, text/string columns string, timestamps timestamp, `date` a
  date/timestamp type.

Any mismatch raises `AssertionError` so a broken storage step fails the pipeline.
Actual result: all three pairs (`noaa_weather_historical`,
`pm25_weather_historical`, `daily_features`) **PASSED** with maximum numeric
difference **0**. Blank wind-measurement codes are stored as null to keep CSV and
Parquet equivalent.

---

## 8. Stage F — PySpark historical ETL and Pandas comparison

**Script:** `src/processing/spark_historical_etl.py`

### 8.1 Spark configuration

- Master: `local[*]`
- App name: `PM25-Historical-Daily-ETL`
- Session timezone: **UTC** (`spark.sql.session.timeZone=UTC`); session config
  also disables the UI and sets 4 shuffle partitions for small local runs.
- **Windows environment fix:** before creating the Spark session, the module sets
  `PYSPARK_PYTHON` and `PYSPARK_DRIVER_PYTHON` to `sys.executable` if not already
  set. Without this, Spark workers on Windows can resolve to the Microsoft Store
  Python stub and fail with socket timeout/worker errors. Tested working with
  PySpark 4.3.0 in `.venv`.

### 8.2 Input schema validation

The job reads `data/processed/hourly/pm25_weather_historical.parquet` and checks
that required columns exist with compatible types:
`location_id` numeric, `location` string, `datetime` timestamp, `pm25` numeric,
and the weather columns numeric. Missing or wrong-typed columns raise
`ValueError`.

### 8.3 Aggregation logic

1. Convert UTC `datetime` to local wall-clock time with
   `from_utc_timestamp(datetime, "America/Denver")`, then extract the local
   calendar `date`.
2. Group by `location_id`, `location`, `date`.
3. Compute `avg`/`max`/`min`/`stddev`/`count` for PM2.5 and `avg`/`count` for
   weather variables. Spark `stddev` is sample standard deviation and returns
   null for one reading, matching Pandas `std(ddof=1)`.
4. Circular mean wind direction: mean of `sin`/`cos` of radians, `atan2`,
   degrees, normalized to `[0, 360)` with `pmod`, and set to null when the
   resultant vector magnitude is below `1e-12`.
5. Coverage fraction: count distinct UTC hour slots with a valid PM2.5 reading
   divided by expected local hours for the date. Expected hours are computed in
   Spark from the difference between UTC instants of consecutive local midnights
   (`to_utc_timestamp`), giving 23/24/25 hours on DST dates.
6. Remove groups with zero PM2.5 readings.
7. Write with a single part file (`coalesce(1).write.mode("overwrite").parquet`)
   to `data/processed/daily/spark_daily_features.parquet`; a single part file
   avoids duplicate output files. The old Spark output is overwritten cleanly.

### 8.4 Read-back validation and comparison

- After writing, the job reads the Parquet directory back with Spark and
  validates the output schema (column order and types: integral counts/ID,
  `date` date type, numeric means/std/coverage).
- The read-back table is converted to Pandas and compared with
  `data/processed/daily/daily_features.csv` on all 21 columns:
  - same row count (2,488) and same `(location_id, date)` key set;
  - same null/non-null pattern in every numeric column;
  - numeric agreement within `rtol=1e-9`, `atol=1e-9`.
- The comparison Markdown report is written to
  `data/quality_reports/spark_vs_pandas_comparison.md`.
- **Any mismatch raises `AssertionError`** and fails the pipeline.

Actual run: **PASSED** — 2,488 rows in both engines, all 21 columns and null
patterns match, maximum absolute numeric difference **3.41e-13** (well within
tolerance). Largest differences are floating-point summation-order effects
(~1e-13); exact zeros appear for counts, min/max and coverage fraction.

---

## 9. Stage G — Test suite

**Tool:** pytest 9.2.0  
**Command:** `.\.venv\Scripts\python.exe -m pytest -q`  
**Actual result:** **34 passed** (about 57 seconds; includes a real Spark
integration test).

Test files and coverage:

| File | Focus |
|---|---|
| `tests/test_noaa_historical.py` | Source-dependent QC accept/reject, blank QC/unverified retention, sentinels, physical ranges, wind 999/calm/variable/missing statuses, timestamp/duplicate removal, SLP 999 retention, PSV reading, interval summaries/report |
| `tests/test_pm25_historical.py` | Archive filtering (location/parameter/units), invalid timestamp/value/negative exclusion, duplicate removal, high/extreme preservation, extraction report |
| `tests/test_pm25_screening.py` | Threshold boundaries (35, 100), value preservation, unexpected unit rejection |
| `tests/test_merge_historical.py` | Nearest matching in both directions, signed offsets, tolerance boundary/unmatched retention, invalid configuration errors, input dedupe and outputs |
| `tests/test_daily_features.py` | Circular mean across north/cancellation/range, DST 23/25-hour days, local date conversion, stats/std/counts, repeated fall-back hour, empty groups removed, file outputs |
| `tests/test_storage.py` | Nested directory creation, CSV/Parquet round-trip, mismatch detection (numeric/rows/columns), failure raising, verification report |
| `tests/test_validate_data.py` | Missing-value table and daily completeness helper including DST expected hours |
| `tests/test_spark_historical_etl.py` | Input schema validation failures, comparison mismatch detection, real Spark ETL on synthetic data with output read-back, schema, null std/wind and DST coverage checks |

All tests use small synthetic datasets in temporary directories; they make no
downloads or API calls, do not read or modify raw data, and do not overwrite
project outputs.

---

## 10. Reproducibility and error handling

### 10.1 How to run

```powershell
# full pipeline in dependency order
.\.venv\Scripts\python.exe run_pipeline.py

# specific stage(s)
.\.venv\Scripts\python.exe run_pipeline.py --stage noaa pm25 screening merge daily verify-parquet spark validate

# list stages
.\.venv\Scripts\python.exe run_pipeline.py --list

# tests
.\.venv\Scripts\python.exe -m pytest -q
```

Each stage logs timings and results to the console and `logs/pipeline.log`.
Failures log the exception and are re-raised (the process exits non-zero); no
stage silently skips invalid input.

### 10.2 Dependencies

`requirements.txt` pins the main libraries used: NumPy 2.5.5, pandas 3.1.2,
PyArrow 26.0.1, PySpark 4.3.0, pytest 9.2.0. A JDK is required by PySpark (it
worked in this environment). PySpark emits a harmless warning that pandas ≥ 3.0
is not fully supported yet; the ETL and tests run successfully with pandas
3.1.2.

### 10.3 Raw data and secrets

Raw NOAA PSV files and OpenAQ `.csv.gz` archives are never modified. The
downloaded GHCNh documentation is stored under `docs/references/`. `.env`
(possible `OPENAQ_API_KEY`) is git-ignored and not used by processing stages.
Existing POC scripts and sample outputs were kept unchanged.

---

## 11. Assumptions and limitations

1. **Weather proxy:** one airport station represents all three monitoring
   locations; local microclimate differences are not captured.
2. **Irregular weather timing:** NOAA observations are not hourly-complete in the
   conventional sense (multiple reports per hour around :00 and :52, median
   interval 52 minutes). The merge uses the nearest observation within 30
   minutes and records the offset.
3. **Sparse PM2.5 coverage:** especially in 2022 (35.9%–50.0% of local hour
   slots by location), increasing to 88.9%–96.1% in 2024. Daily records include
   reading counts and coverage fraction; downstream modelling should use these
   to filter or weight days.
4. **Missing weather variables:** altimeter is often blank, and wind direction is
   missing for calm/variable conditions (and for excluded values). No synthetic
   values or interpolation were created.
5. **Blank GHCNh QC codes:** undefined for sources 223/343 in Table 3; retained
   and flagged as unverified (rule tested; zero retained in this dataset because
   those records were wind-direction 999 values).
6. **Partial local day 2025-01-01:** three local-midnight PM2.5 readings have no
   matching 2025 weather because NOAA files end in 2024; rows are preserved with
   reading counts/coverage exposing the partial day.
7. **Screening labels are not validity verdicts:** high/extreme PM2.5 values are
   kept; no rows are removed based on concentration.
8. **Scope:** Week 2 ends at analysis-ready daily features and validated storage;
   no ML model is trained or evaluated.
