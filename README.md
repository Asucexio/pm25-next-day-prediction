# Predicting Next-Day PM2.5 Levels Using Air Quality and Weather Data

This repository contains the **Week 2 data-engineering pipeline** for a project that
will eventually predict next-day PM2.5 concentrations in Albuquerque, New Mexico.
Week 2 focuses on turning the raw historical air-quality and weather archives into
clean, validated, analysis-ready hourly and daily datasets.

> **Scope note:** This phase finishes the historical data pipeline only. No
> machine-learning model is trained, tuned, or evaluated here.

## What the pipeline does

1. **Cleans NOAA GHCNh weather observations** for station `USW00023050`
   (Albuquerque International Airport, 2022–2024) using the official GHCNh
   documentation, including source-dependent quality codes and wind-direction
   handling.
2. **Extracts OpenAQ PM2.5 observations** for three Albuquerque locations from
   2,587 downloaded archive files.
3. **Adds descriptive PM2.5 screening flags** (`normal`, `high`, `extreme`)
   without deleting high or extreme values.
4. **Merges each PM2.5 observation** with the nearest weather observation (UTC,
   configurable tolerance, default 30 minutes) and records the matched weather
   timestamp and offset.
5. **Builds daily features** on the `America/Denver` local calendar date,
   including PM2.5 statistics, weather means, a circular mean wind direction,
   observation counts, and a DST-aware hourly coverage fraction.
6. **Saves CSV and typed PyArrow Parquet outputs** and verifies that both
   formats contain equivalent data.
7. **Reproduces the daily aggregation in PySpark** (`local[*]`) from the merged
   historical Parquet file, reads the output back, and compares it with Pandas.
8. **Runs comprehensive validation** and writes readable quality reports to
   `data/quality_reports/`.
9. **Runs the pytest suite** on small synthetic datasets without any downloads
   or API calls and without touching the raw data.

## Quick start

Run these commands from the project root. On Windows PowerShell the virtual
environment Python is `.\.venv\Scripts\python.exe`; on other systems use
`python` after activating the environment.

```powershell
# 1. Install dependencies (only needed on a fresh environment)
.\.venv\Scripts\python.exe -m pip install -r requirements.txt

# 2. List the pipeline stages
.\.venv\Scripts\python.exe run_pipeline.py --list

# 3. Run the complete historical pipeline (all 8 stages, in order)
.\.venv\Scripts\python.exe run_pipeline.py

# 4. Run one stage, for example only NOAA weather processing
.\.venv\Scripts\python.exe run_pipeline.py --stage noaa

# 5. Run the test suite
.\.venv\Scripts\python.exe -m pytest -q
```

Every stage can also be run directly as a module, for example:

```powershell
.\.venv\Scripts\python.exe -m src.processing.noaa_historical
.\.venv\Scripts\python.exe -m src.processing.pm25_historical
.\.venv\Scripts\python.exe -m src.processing.pm25_screening
.\.venv\Scripts\python.exe -m src.processing.merge_historical --tolerance 30min
.\.venv\Scripts\python.exe -m src.features.daily_features
.\.venv\Scripts\python.exe -m src.processing.verify_parquet_outputs
.\.venv\Scripts\python.exe -m src.processing.spark_historical_etl
.\.venv\Scripts\python.exe -m src.processing.validate_data
```

The merge tolerance is configurable, e.g.
`--tolerance 45min` or `--tolerance 1h`. The Spark module sets
`PYSPARK_PYTHON`/`PYSPARK_DRIVER_PYTHON` to the active interpreter automatically
so Windows workers use the project virtual environment.

## Pipeline stages

| Stage | Module | Main outputs |
|---|---|---|
| `noaa` | `src/processing/noaa_historical.py` | Cleaned weather observations (`noaa_weather_historical.csv/.parquet`) and NOAA quality reports |
| `pm25` | `src/processing/pm25_historical.py` | Historical PM2.5 observations (`pm25_historical_hourly.csv`) and extraction report |
| `screening` | `src/processing/pm25_screening.py` | `pm25_historical_quality_flagged.csv` with screening flags |
| `merge` | `src/processing/merge_historical.py` | `pm25_weather_historical.csv/.parquet`, merge report, unmatched rows |
| `daily` | `src/features/daily_features.py` | `daily_features.csv/.parquet` (America/Denver daily features) |
| `verify-parquet` | `src/processing/verify_parquet_outputs.py` | `data/quality_reports/parquet_verification.md` |
| `spark` | `src/processing/spark_historical_etl.py` | `spark_daily_features.parquet` and `spark_vs_pandas_comparison.md` |
| `validate` | `src/processing/validate_data.py` | `data_quality_summary.md` plus missing-value, coverage, daily-completeness and validation files |

## Key results (actual run)

| Dataset | Rows | Columns | Time range |
|---|---:|---:|---|
| Cleaned NOAA weather observations | 36,953 | 12 | 2022-01-01 00:00 UTC → 2024-12-31 23:52 UTC |
| Historical PM2.5 observations | 54,971 | 7 | 2022-01-01 08:00 UTC → 2025-01-01 07:00 UTC |
| Merged PM2.5 + weather | 54,971 | 18 | Same UTC range as PM2.5 |
| Daily features (Pandas) | 2,488 | 21 | 2022-01-01 → 2025-01-01 (local dates) |
| Daily features (PySpark) | 2,488 | 21 | Same local dates; matches Pandas within 3.41e-13 |

- **PM2.5 locations:** South Valley (`815`, 18,082 records), Jefferson (`827`,
  18,673 records), Del Norte (`2178`, 18,216 records).
- **NOAA processing:** 36,953 raw rows → 36,953 output rows; 6,475 individual
  values set to missing (6,474 wind-direction `999` codes that are not compass
  bearings, 1 suspect quality code). No timestamps were removed.
- **Merge:** 54,950 of 54,971 PM2.5 rows matched a weather observation (99.962%);
  21 unmatched rows (0.038%, 7 per location) are kept with missing weather
  fields and listed in `unmatched_pm25_observations.csv`. Maximum absolute time
  offset is 8 minutes; no interpolation was applied.
- **PM2.5 screening:** normal 54,535; high 422; extreme 14 (high/extreme values
  are retained).
- **Validation:** 19 checks — 16 PASS, 3 WARN, 0 FAIL. Warnings describe real
  sparsity in PM2.5 coverage (average daily coverage fraction 0.921; 1,635 of
  2,488 location-days have a reading in every local hour).
- **Tests:** 34 passed with pytest (`34 passed in ~57 s`), including a real
  PySpark integration test on synthetic data.

## Important data notes and limitations

- **NOAA weather is not continuous hourly data.** The station reports synoptic
  observations at irregular minutes, with a median interval of 52 minutes and
  most common intervals of 60, 8 and 52 minutes (about 32–34 observations per
  day, sometimes multiple observations in one hour). Coverage reports therefore
  describe *actual observation timestamps*.
- **One shared weather station is used as a nearby proxy** for all three
  air-quality locations. Weather at the airport may differ from conditions at a
  monitoring site.
- **PM2.5 coverage is sparse in places**, especially 2022 (35.9%–50.0% of local
  hour slots) compared with 2024 (88.9%–96.1%). Daily rows carry
  `pm25_readings` and `pm25_coverage_fraction` so downstream users can filter or
  weight by completeness.
- **Missing weather values are expected** (for example altimeter is blank in
  about 23.4% of weather rows / 32.7% of merged rows, and wind direction is
  missing for calm/variable winds). They are preserved as missing; nothing was
  interpolated.
- **PM2.5 screening categories** are descriptive thresholds (normal ≤ 35,
  high > 35 to ≤ 100, extreme > 100 µg/m³), not official sensor-validity
  certifications.
- **A small partial day on 2025-01-01** appears because three PM2.5 readings
  convert to local midnight on 2025-01-01, while the NOAA weather files end in
  2024. Those rows are preserved and show zero weather readings.
- **GHCNh blank quality codes** are not defined for sources 223/343 in Table 3
  of the documentation; the pipeline retains such values and flags them as
  unverified. In this dataset the blank QC records occurred on wind-direction
  `999` values that were already excluded as non-bearings. This uncertainty is
  documented in `docs/data_pipeline_documentation.md` and the NOAA quality
  report.

## Project layout

```text
PM25-Prediction/
├── run_pipeline.py                  # orchestrator (all stages or --stage)
├── requirements.txt
├── README.md
├── src/
│   ├── config.py                    # central paths, rules, thresholds, schemas
│   ├── logging_config.py
│   ├── storage.py                   # CSV/Parquet writers + verification
│   ├── utils.py
│   ├── features/
│   │   └── daily_features.py        # daily aggregation + circular wind mean
│   ├── processing/
│   │   ├── noaa_historical.py       # Task A: NOAA GHCNh processing
│   │   ├── pm25_historical.py       # Task A/support: OpenAQ PM2.5 extraction
│   │   ├── pm25_screening.py        # screening flags (high/extreme preserved)
│   │   ├── merge_historical.py      # Task B: nearest-time merge
│   │   ├── verify_parquet_outputs.py# Task D/E: CSV/Parquet verification
│   │   ├── validate_data.py         # Task D: comprehensive validation reports
│   │   └── spark_historical_etl.py  # Task F: PySpark ETL + Pandas comparison
│   └── ingestion/                   # existing download/ingestion scripts (kept)
├── tests/                           # pytest suite on synthetic data
├── data/
│   ├── raw/                         # raw NOAA PSV + OpenAQ archives (unchanged)
│   ├── processed/hourly/            # cleaned/merged hourly outputs
│   ├── processed/daily/             # daily features (Pandas + Spark)
│   └── quality_reports/             # generated reports
├── docs/
│   ├── data_pipeline_documentation.md
│   ├── data_quality_report.md
│   ├── week_2_completion_report.md
│   └── references/                  # official GHCNh documentation copy
└── logs/                            # runtime logs (git-ignored)
```

## Where to read more

- **Pipeline documentation:** `docs/data_pipeline_documentation.md`
- **Data quality report (actual numbers):** `docs/data_quality_report.md`
- **Week 2 completion report:** `docs/week_2_completion_report.md`
- **Generated machine-readable / readable reports:**
  `data/quality_reports/data_quality_summary.md`,
  `noaa_weather_quality_report.md`, `pm25_extraction_report.md`,
  `merge_report.md`, `parquet_verification.md`,
  `spark_vs_pandas_comparison.md`, and their CSV/JSON companions.
- **Official GHCNh rules used:** `docs/references/ghcnh_DOCUMENTATION.pdf`
  (text copy: `ghcnh_DOCUMENTATION.txt`).

## Raw data and secrets

- Raw files under `data/raw/` are never modified by the pipeline.
- `.env` may contain an `OPENAQ_API_KEY` for the ingestion scripts; it is not
  printed, logged, or required by the processing/validation stages. `.env` is
  git-ignored.
- Existing sample/POC scripts and sample outputs (for example
  `pm25_hourly.csv`, `noaa_weather_hourly.csv`, `pm25_weather_hourly.*`,
  `hourly_quality_report.txt`) were left in place.
