# Week 2 Completion Report

**Project:** Predicting Next-Day PM2.5 Levels Using Air Quality and Weather Data  
**Phase:** Week 2 — historical data engineering pipeline  
**Status:** Complete for Week 2 scope; **no machine-learning model is complete yet**
(this phase stops at validated, analysis-ready daily features and reports).

---

## 1. Task completion summary

| Task | Description | Status | Key result |
|---|---|---|---|
| **A** | NOAA historical weather processing and PM2.5 historical extraction | **Complete** | 36,953 cleaned weather observations; 54,971 valid PM2.5 records from 2,587 archives |
| **B** | Merge historical PM2.5 with weather | **Complete** | 54,971 merged rows; 54,950 matched (99.962%); 21 unmatched preserved and reported; nearest UTC match with 30-min configurable tolerance; weather timestamp and offset stored; no interpolation |
| **C** | Daily aggregation (America/Denver) | **Complete** | 2,488 location-date rows, 21 columns, with PM2.5 statistics, weather means, circular wind mean, valid counts and DST-aware coverage; empty groups removed |
| **D** | Comprehensive data-quality validation reports | **Complete** | 19 checks (16 PASS, 3 WARN, 0 FAIL); readable summary + CSV/JSON reports in `data/quality_reports/` |
| **E** | CSV + Parquet storage and equivalence | **Complete** | Three output pairs written with PyArrow, typed schemas verified, CSV↔Parquet equivalent with max diff 0 |
| **F** | PySpark historical ETL + Pandas comparison | **Complete** | `local[*]` Spark job reads merged historical Parquet, validates schema, aggregates timezone-correct daily features, writes/reads back `spark_daily_features.parquet`; matches Pandas on 2,488 rows and 21 columns (max diff 3.41e-13) |
| **G** | Pytest suite on synthetic data | **Complete** | **34 passed** (~57 s), including a real PySpark integration test; no downloads/API calls; raw data untouched |
| **H** | Documentation and reproducibility | **Complete** | `README.md`, three docs, `run_pipeline.py` (`all` or `--stage`), `requirements.txt`, centralized config/logging, updated `.gitignore` |

---

## 2. Actual record counts and processing outcomes

### 2.1 NOAA GHCNh weather (Task A)

- Raw input: 3 PSV files for station `USW00023050` (Albuquerque International
  Airport), years 2022–2024: **36,953 rows** (12,345 + 12,300 + 12,308).
- Output: **36,953 rows, 12 columns**, UTC 2022-01-01 00:00 → 2024-12-31 23:52.
- Invalid timestamp rows removed: **0**; duplicate timestamp rows removed: **0**.
- Variable values excluded (set to missing, rows preserved): **6,475**:
  - 6,474 wind-direction `999` codes (not compass bearings; calm/variable
    statuses recorded with wind speed preserved),
  - 1 suspect quality code on wind speed.
- Blank cells are reported as missing; no data were invented.
- SLP `999.0 hPa` values are legitimate and retained.
- Actual observation spacing: **not continuous hourly**; median interval
  **52 min**, most common intervals **60, 8, 52 min**, ~32–34 observations/day,
  max gap 65 min; only 1 gap > 60 min, none > 6 h.
- Wind statuses: valid 30,442; calm 4,728; variable 1,327; missing 456.

### 2.2 PM2.5 extraction and screening (Task A/support)

- OpenAQ archives: **2,587** `.csv.gz` files read, 0 failed; **299,273** raw rows.
- Excluded: 244,302 rows with parameters other than PM2.5; 0 non-target
  locations, 0 bad units, 0 invalid timestamps/values, 0 negatives, 0
  duplicates.
- Valid PM2.5 records: **54,971** (South Valley 18,082; Jefferson 18,673;
  Del Norte 18,216), all units `µg/m³`, UTC range 2022-01-01 08:00 →
  2025-01-01 07:00, min 0.0, max 300.8 µg/m³.
- Screening flags (descriptive, values retained): normal **54,535**, high
  **422**, extreme **14**.

### 2.3 Merge (Task B)

- Merged rows: **54,971** (18 columns).
- Matched: **54,950**; unmatched: **21** (0.038%; 7 per location), all at the
  end of 2025-01-01 UTC after NOAA 2024 data ends; preserved with null weather
  fields and listed in `unmatched_pm25_observations.csv`.
- Matching: `merge_asof` nearest on UTC, tolerance 30 min (configurable);
  maximum absolute offset **8 min**; no interpolation.
- Missing weather among merged rows: temperature 24; dew point 24; station
  pressure 405; sea-level pressure 505; altimeter 17,976 (32.70%); wind speed
  60; wind direction 10,006 (18.20%).

### 2.4 Daily features (Task C)

- Daily rows: **2,488** across 3 locations (21 columns), local date range
  2022-01-01 → 2025-01-01.
- Per location: South Valley 814 days; Jefferson 855 days; Del Norte 819 days
  (within a 1,097-day span; 803 missing location-days per dataset).
- Hour-slot coverage by location: South Valley 68.68%; Jefferson 70.92%;
  Del Norte 69.19%.
- Daily coverage fraction: mean 0.9205, median 1.0; 1,635 days with every local
  hour; 219 days below 75%; 144 days below 50%; `pm25_std` null on 86
  single-reading days.
- DST handled correctly: 2024-03-10 uses 23 expected hours; 2024-11-03 uses 25
  and counts the repeated hour as two UTC slots.
- Sum of daily `pm25_readings` = 54,971 = merged rows; 0 empty groups.

### 2.5 Storage, Spark and validation (Tasks D–F)

- CSV↔Parquet: all 3 pairs passed with max numeric difference 0
  (`noaa_weather_historical`, `pm25_weather_historical`, `daily_features`).
- Spark daily output: **2,488 rows, 21 columns**; read back and verified;
  Spark vs Pandas passed with max abs numeric difference **3.41e-13** at
  `rtol=1e-9, atol=1e-9`; null patterns and keys match exactly.
- Validation: **19 checks = 16 PASS, 3 WARN, 0 FAIL**; overall status `WARN`.
  Warnings are expected data limitations:
  1. missing local dates inside location spans (2,409 entries across
     hourly/daily tables; 803 per dataset),
  2. sparse PM2.5 observation coverage by location,
  3. daily PM2.5 temporal completeness (only 1,635/2,488 days have every local
     hour covered).

---

## 3. Test results

- Command: `.\.venv\Scripts\python.exe -m pytest -q`
- Result: **34 passed, 0 failed** in about **57 seconds**.
- Warnings during tests are from PySpark notifying that pandas ≥ 3.0 is not yet
  fully supported (pandas 3.1.2 is installed); all Spark assertions pass.
- Coverage includes:
  - NOAA source-dependent QC accept/reject, blank-QC/unverified behavior,
    sentinels, physical ranges, wind `999`/calm/variable/missing, timestamp and
    duplicate handling, SLP `999` retention, PSV reading, interval summaries;
  - PM2.5 archive filtering/units/negative/invalid/dedupe and high/extreme
    preservation;
  - screening thresholds (35/100) and unit rejection;
  - merge nearest matching, signed offsets, tolerance/unmatched retention,
    invalid configuration, duplicate handling;
  - daily local-date conversion, DST 23/25-hour days, circular wind mean,
    statistics/counts, empty group removal, repeated fall-back hour;
  - CSV/Parquet round-trip, mismatch detection and failure raising;
  - validation helper tables;
  - real PySpark ETL on synthetic data (input schema validation, read-back
    output schema, null patterns, DST coverage) plus comparison mismatch tests.

---

## 4. Files created / modified

### 4.1 New Python modules and tests

- Foundation: `src/__init__.py`, `src/config.py`, `src/logging_config.py`,
  `src/storage.py`, `src/utils.py`
- Processing/features:
  - `src/processing/__init__.py`
  - `src/processing/noaa_historical.py`
  - `src/processing/pm25_historical.py`
  - `src/processing/pm25_screening.py`
  - `src/processing/merge_historical.py`
  - `src/processing/verify_parquet_outputs.py`
  - `src/processing/validate_data.py`
  - `src/processing/spark_historical_etl.py`
  - `src/features/__init__.py`
  - `src/features/daily_features.py`
- Orchestrator: `run_pipeline.py`
- Tests: `tests/conftest.py`, `tests/test_noaa_historical.py`,
  `tests/test_pm25_historical.py`, `tests/test_pm25_screening.py`,
  `tests/test_merge_historical.py`, `tests/test_daily_features.py`,
  `tests/test_storage.py`, `tests/test_validate_data.py`,
  `tests/test_spark_historical_etl.py`

### 4.2 Documentation and configuration files

- `README.md` (new)
- `docs/data_pipeline_documentation.md` (new)
- `docs/data_quality_report.md` (new)
- `docs/week_2_completion_report.md` (new)
- `docs/references/ghcnh_DOCUMENTATION.pdf` and
  `docs/references/ghcnh_DOCUMENTATION.txt` (official GHCNh documentation
  reference copies)
- `requirements.txt` (new)
- `.gitignore` (updated to ignore `.env`, virtual environment, caches, logs;
  raw data not ignored or deleted)

### 4.3 Processed data outputs

**New/updated historical outputs (intended overwrite of sample daily/Spark
outputs):**

- `data/processed/hourly/noaa_weather_historical.csv` / `.parquet` (36,953 rows)
- `data/processed/hourly/pm25_historical_hourly.csv` (54,971 rows; reproduced
  identical to existing full extraction and verified field-by-field)
- `data/processed/hourly/pm25_historical_quality_flagged.csv` (54,971 rows)
- `data/processed/hourly/pm25_weather_historical.csv` / `.parquet` (54,971 rows)
- `data/processed/daily/daily_features.csv` / `.parquet` (2,488 rows,
  replacing the earlier 1-row sample output)
- `data/processed/daily/spark_daily_features.parquet/` (Spark output directory,
  single part file with `_SUCCESS`, overwritten from earlier sample output)

**Generated reports in `data/quality_reports/`:**

- `data_quality_summary.md`, `validation_results.json`,
  `missing_values.csv`, `coverage_by_location.csv`, `coverage_by_year.csv`,
  `coverage_by_variable.csv`, `daily_completeness_by_location.csv`,
  `daily_completeness_by_day.csv`
- `noaa_weather_quality_report.md`, `noaa_excluded_values.csv`,
  `noaa_qc_source_combinations.csv`, `noaa_processing_summary.json`
- `pm25_extraction_report.md`, `pm25_extraction_summary.json`
- `merge_report.md`, `merge_summary.json`, `unmatched_pm25_observations.csv`
- `parquet_verification.md`, `spark_vs_pandas_comparison.md`

The existing `hourly_quality_report.txt` and earlier POC scripts/outputs
(`pm25_hourly.csv`, `noaa_weather_hourly.csv`, `pm25_weather_hourly.*`, old
processing/ingestion modules) were left in place untouched. Raw files under
`data/raw/` were not modified. `pypdf` (used only to extract text from the
GHCNh PDF for reference) was uninstalled from the project environment after
use.

---

## 5. Exact commands used

Run from the project root in PowerShell:

```powershell
# dependencies (already installed in .venv)
.\.venv\Scripts\python.exe -m pip install -r requirements.txt

# run the whole historical pipeline (all 8 stages)
.\.venv\Scripts\python.exe run_pipeline.py

# list stages
.\.venv\Scripts\python.exe run_pipeline.py --list

# run a single stage / custom merge tolerance
.\.venv\Scripts\python.exe run_pipeline.py --stage noaa
.\.venv\Scripts\python.exe -m src.processing.merge_historical --tolerance 30min

# run tests
.\.venv\Scripts\python.exe -m pytest -q
```

Final full pipeline run exited with code **0** and logged
`Pipeline finished successfully (8 stage(s))`. Individual module commands also
completed successfully; the Spark ETL final run passed comparison and tests.

---

## 6. Limitations and notes for the next phase

1. **PM2.5 sparsity is the biggest modelling caveat:** coverage is much lower in
   2022 (35.9%–50.0% of local hour slots) than in 2024 (88.9%–96.1%). Use daily
   coverage/readings to filter or weight training data, and avoid treating
   missing days as zero PM2.5.
2. **Weather is a shared airport proxy with irregular report times:** merge uses
   nearest UTC observation within 30 minutes (actual max offset 8 min); no
   interpolation. Airport weather may differ from site conditions.
3. **Missing weather fields** (altimeter especially, plus calm/variable wind
   directions) should be handled consciously in feature selection/imputation;
   no synthetic values were inserted in Week 2 outputs.
4. **Partial 2025-01-01 local day** and 21 unmatched late-2024/2025 UTC rows are
   kept but flagged through null weather and reading counts; downstream split
   logic should exclude or handle them explicitly.
5. **QC uncertainty:** blank GHCNh QC codes are retained as unverified per the
   documented policy; source-dependent QC rules are based on official GHCNh
   Table 3. The raw files remain available for any future re-check.
6. **No ML model yet:** Week 3 should build lag/rolling/weather features and
   train/evaluate next-day PM2.5 models using the validated `daily_features`
   dataset and documented coverage caveats.

---

## 7. Quick verification checklist

- [x] Raw NOAA and OpenAQ data preserved unchanged
- [x] NOAA Table 3 source-dependent QC documented, tested and applied
- [x] Wind 999 not treated as a bearing; speed/status preserved
- [x] High/extreme PM2.5 retained and screened, not deleted
- [x] Merge UTC-consistent, nearest with configurable tolerance, offsets stored,
      unmatched reported, no interpolation
- [x] Daily America/Denver local dates, counts, circular wind mean, DST-aware
      coverage, no misleading empty groups
- [x] Validation reports readable in `data/quality_reports/`
- [x] CSV + PyArrow Parquet written and verified equivalent
- [x] PySpark `local[*]` ETL validated, read back, compared with Pandas, fails
      loudly on mismatch
- [x] Pytest suite 34 passed on synthetic data
- [x] README + three docs written with actual results
- [x] Pipeline executable from project root with centralized config/logging
