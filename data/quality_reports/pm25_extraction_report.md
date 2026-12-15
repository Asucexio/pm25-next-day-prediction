# OpenAQ Historical PM2.5 Extraction Report

- Archive files found: 2,587
- Archive files read successfully: 2,587 (failed: 0)
- Raw rows read: 299,273
- Valid PM2.5 records written: **54,971**
- Locations: 3 (815, 827, 2178)
- UTC date range: `2022-01-01T08:00:00+00:00` to `2025-01-01T07:00:00+00:00`
- Expected units: `µg/m³` (observed raw units: {'µg/m³': 54971})

## Records excluded during extraction

| Reason | Rows |
|---|---:|
| Non-target location | 0 |
| Parameter other than PM2.5 | 244,302 |
| Unexpected units | 0 |
| Invalid timestamp | 0 |
| Invalid / missing value | 0 |
| Negative PM2.5 value | 0 |
| Duplicate (location_id, datetime) | 0 |

Blank/negative PM2.5 values are not physically meaningful for mass concentration and are excluded. The original raw archive files are never modified.

## Records by location (UTC)

| Location ID | Location | Records | Min | Mean | Max |
|---:|---|---:|---:|---:|---:|
| 815 | South Valley | 18,082 | 0.00 | 8.15 | 300.80 |
| 827 | Jefferson | 18,673 | 0.00 | 7.06 | 111.90 |
| 2178 | Del Norte | 18,216 | 0.00 | 5.36 | 101.20 |

## Records by local year (America/Denver)

| Local year | Records |
|---|---:|
| 2022 | 11,316 |
| 2023 | 19,030 |
| 2024 | 24,622 |
| 2025 | 3 |

## Notes

- Timestamps are converted from the original OpenAQ ISO strings (with UTC offsets) to UTC.
- Local timezone conversion (`America/Denver`) is applied later, during daily aggregation.
- PM2.5 screening categories (`normal` <= 35, `high` 35-100, `extreme` > 100 µg/m³) are recorded by `src/processing/flag_pm25_quality.py`; high/extreme values are preserved.
- The UTC date range includes a few hours of 1 January 2025 because local New Year's Eve observations convert to UTC hours on the next calendar day.

## Output

- `data/processed/hourly/pm25_historical_hourly.csv`
- `data/quality_reports/pm25_extraction_summary.json`
