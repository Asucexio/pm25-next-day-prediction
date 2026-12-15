"""Historical OpenAQ PM2.5 extraction (Week 2 support module).

Reads the downloaded daily OpenAQ archives (``data/raw/openaq/location-*.csv.gz``),
keeps the three selected Albuquerque locations and the ``pm25`` parameter,
converts timestamps to UTC, validates units/values, removes duplicates and
records every exclusion reason for the quality report.

Output
------
data/processed/hourly/pm25_historical_hourly.csv
data/quality_reports/pm25_extraction_report.md
data/quality_reports/pm25_extraction_summary.json
"""

from __future__ import annotations

import logging
import unicodedata
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pandas as pd

from src.config import (
    OPENAQ_LOCATIONS,
    OPENAQ_PM25_PARAMETERS,
    OPENAQ_RAW_DIR,
    PM25_EXPECTED_UNITS,
    PM25_EXTRACTION_REPORT_MD,
    PM25_EXTRACTION_SUMMARY_JSON,
    PM25_HOURLY_CSV,
    PM25_OUTPUT_COLUMNS,
)
from src.logging_config import configure_logging
from src.storage import write_csv
from src.utils import write_json

logger = logging.getLogger(__name__)


@dataclass
class Pm25ExtractionResult:
    """Extracted PM2.5 observations and summary statistics."""

    pm25: pd.DataFrame
    summary: dict[str, Any]


def _normalize_text(value: Any) -> str:
    return unicodedata.normalize("NFC", str(value)).strip()


def extract_pm25_archives(
    raw_dir: Path = OPENAQ_RAW_DIR,
    output_csv: Path = PM25_HOURLY_CSV,
    report_md: Path = PM25_EXTRACTION_REPORT_MD,
    summary_json: Path = PM25_EXTRACTION_SUMMARY_JSON,
    write_outputs: bool = True,
) -> Pm25ExtractionResult:
    """Extract and validate historical PM2.5 records from OpenAQ archives."""
    files = sorted(raw_dir.glob("location-*.csv.gz"))
    if not files:
        raise FileNotFoundError(f"No OpenAQ archives (location-*.csv.gz) found in {raw_dir}")

    expected_units = _normalize_text(PM25_EXPECTED_UNITS)
    logger.info("Found %d OpenAQ archive files", len(files))

    totals = {
        "files_found": len(files),
        "files_read": 0,
        "files_failed": 0,
        "raw_rows_read": 0,
        "non_target_location_rows": 0,
        "non_pm25_rows": 0,
        "invalid_timestamp_rows": 0,
        "invalid_or_missing_value_rows": 0,
        "negative_value_rows": 0,
        "unexpected_unit_rows": 0,
        "duplicate_location_timestamp_rows": 0,
    }
    errors: list[dict[str, str]] = []
    frames: list[pd.DataFrame] = []
    units_seen: dict[str, int] = {}
    parameters_seen: dict[str, int] = {}

    for index, file in enumerate(files, start=1):
        try:
            frame = pd.read_csv(file)
        except Exception as error:  # noqa: BLE001 - report the exact file/error and continue
            totals["files_failed"] += 1
            errors.append({"file": file.name, "error": str(error)})
            logger.error("Failed to read %s: %s", file.name, error)
            continue

        totals["files_read"] += 1
        totals["raw_rows_read"] += len(frame)

        if "location_id" not in frame.columns:
            errors.append({"file": file.name, "error": "missing location_id column"})
            logger.warning("%s has no location_id column; skipped", file.name)
            continue

        frame["location_id"] = pd.to_numeric(frame["location_id"], errors="coerce")
        target_mask = frame["location_id"].isin(OPENAQ_LOCATIONS.keys())
        totals["non_target_location_rows"] += int((~target_mask).sum())
        frame = frame.loc[target_mask].copy()

        if "parameter" in frame.columns:
            params_normalized = frame["parameter"].astype(str).str.lower().str.strip()
            for param in params_normalized:
                parameters_seen[param] = parameters_seen.get(param, 0) + 1
            pm_mask = params_normalized.isin(OPENAQ_PM25_PARAMETERS)
            totals["non_pm25_rows"] += int((~pm_mask).sum())
            frame = frame.loc[pm_mask].copy()
        else:
            errors.append({"file": file.name, "error": "missing parameter column"})
            continue

        if frame.empty:
            continue

        # Units check before parsing values.
        if "units" in frame.columns:
            units_norm = frame["units"].map(_normalize_text)
            for unit in units_norm:
                units_seen[unit] = units_seen.get(unit, 0) + 1
            unit_ok = units_norm.eq(expected_units)
            bad_units = ~unit_ok
            totals["unexpected_unit_rows"] += int(bad_units.sum())
            frame = frame.loc[unit_ok].copy()
            if frame.empty:
                continue

        frame["datetime"] = pd.to_datetime(frame["datetime"], utc=True, errors="coerce")
        frame["value"] = pd.to_numeric(frame["value"], errors="coerce")

        invalid_time = frame["datetime"].isna()
        invalid_value = frame["value"].isna()
        negative = frame["value"] < 0
        totals["invalid_timestamp_rows"] += int(invalid_time.sum())
        totals["invalid_or_missing_value_rows"] += int((invalid_value & ~invalid_time).sum())
        totals["negative_value_rows"] += int((negative & ~invalid_value & ~invalid_time).sum())

        frame = frame.loc[~invalid_time & ~invalid_value & ~negative].copy()
        if frame.empty:
            continue

        frame["location"] = frame["location_id"].astype(int).map(OPENAQ_LOCATIONS)
        for column in ("lat", "lon"):
            if column not in frame.columns:
                frame[column] = pd.NA
            frame[column] = pd.to_numeric(frame[column], errors="coerce")

        selected = pd.DataFrame(
            {
                "location_id": frame["location_id"].astype(int),
                "location": frame["location"],
                "datetime": frame["datetime"],
                "lat": frame["lat"],
                "lon": frame["lon"],
                "pm25": frame["value"].astype(float),
                "pm25_units": expected_units,
            }
        )
        frames.append(selected)

        if index % 500 == 0 or index == len(files):
            logger.info("Processed %d/%d archive files", index, len(files))

    if not frames:
        raise ValueError("No PM2.5 records were extracted from the OpenAQ archives.")

    historical = pd.concat(frames, ignore_index=True)
    historical = historical.sort_values(["location_id", "datetime"], kind="mergesort")

    duplicate_mask = historical.duplicated(subset=["location_id", "datetime"], keep="first")
    totals["duplicate_location_timestamp_rows"] = int(duplicate_mask.sum())
    if duplicate_mask.any():
        logger.warning(
            "Removed %d duplicate (location_id, datetime) rows",
            totals["duplicate_location_timestamp_rows"],
        )
    historical = historical.loc[~duplicate_mask].reset_index(drop=True)
    historical = historical[PM25_OUTPUT_COLUMNS]

    per_location = (
        historical.groupby(["location_id", "location"])["pm25"]
        .agg(records="count", pm25_min="min", pm25_mean="mean", pm25_max="max")
        .reset_index()
    )
    historical_with_year = historical.assign(local_year=historical["datetime"].dt.tz_convert("America/Denver").dt.year)
    by_year = historical_with_year.groupby("local_year").size().to_dict()
    by_location = (
        historical.groupby("location")["pm25"].count().to_dict()
    )

    summary: dict[str, Any] = {
        "source_directory": str(raw_dir),
        "totals": totals,
        **totals,
        "units_seen_raw": units_seen,
        "parameters_seen_raw": parameters_seen,
        "valid_records": int(len(historical)),
        "unique_locations": int(historical["location_id"].nunique()),
        "location_ids": sorted(int(x) for x in historical["location_id"].unique()),
        "first_datetime_utc": historical["datetime"].min().isoformat() if len(historical) else None,
        "last_datetime_utc": historical["datetime"].max().isoformat() if len(historical) else None,
        "records_by_location": {str(k): int(v) for k, v in by_location.items()},
        "records_by_local_year": {str(k): int(v) for k, v in by_year.items()},
        "per_location_statistics": per_location.to_dict(orient="records"),
        "errors": errors,
        "extraction_note": (
            "OpenAQ PM2.5 observations are hourly-ish sensor records; coverage is "
            "sparse in places and is reported per location/year in the validation report."
        ),
    }

    result = Pm25ExtractionResult(pm25=historical, summary=summary)
    if write_outputs:
        write_csv(historical, output_csv)
        write_json(summary, summary_json)
        report_md.parent.mkdir(parents=True, exist_ok=True)
        report_md.write_text(render_pm25_report(summary), encoding="utf-8")
        logger.info("Wrote PM2.5 extraction report: %s", report_md)
    return result


def render_pm25_report(summary: dict[str, Any]) -> str:
    """Render a concise Markdown report for PM2.5 extraction."""
    t = summary["totals"]
    lines = [
        "# OpenAQ Historical PM2.5 Extraction Report",
        "",
        f"- Archive files found: {t['files_found']:,}",
        f"- Archive files read successfully: {t['files_read']:,} (failed: {t['files_failed']})",
        f"- Raw rows read: {t['raw_rows_read']:,}",
        f"- Valid PM2.5 records written: **{summary['valid_records']:,}**",
        f"- Locations: {summary['unique_locations']} ({', '.join(str(x) for x in summary['location_ids'])})",
        f"- UTC date range: `{summary['first_datetime_utc']}` to `{summary['last_datetime_utc']}`",
        f"- Expected units: `{PM25_EXPECTED_UNITS}` (observed raw units: {summary['units_seen_raw']})",
        "",
        "## Records excluded during extraction",
        "",
        "| Reason | Rows |",
        "|---|---:|",
        f"| Non-target location | {t['non_target_location_rows']:,} |",
        f"| Parameter other than PM2.5 | {t['non_pm25_rows']:,} |",
        f"| Unexpected units | {t['unexpected_unit_rows']:,} |",
        f"| Invalid timestamp | {t['invalid_timestamp_rows']:,} |",
        f"| Invalid / missing value | {t['invalid_or_missing_value_rows']:,} |",
        f"| Negative PM2.5 value | {t['negative_value_rows']:,} |",
        f"| Duplicate (location_id, datetime) | {t['duplicate_location_timestamp_rows']:,} |",
        "",
        "Blank/negative PM2.5 values are not physically meaningful for mass concentration "
        "and are excluded. The original raw archive files are never modified.",
        "",
        "## Records by location (UTC)",
        "",
        "| Location ID | Location | Records | Min | Mean | Max |",
        "|---:|---|---:|---:|---:|---:|",
    ]
    for row in summary["per_location_statistics"]:
        lines.append(
            f"| {int(row['location_id'])} | {row['location']} | {int(row['records']):,} | "
            f"{row['pm25_min']:.2f} | {row['pm25_mean']:.2f} | {row['pm25_max']:.2f} |"
        )
    lines.extend(
        [
            "",
            "## Records by local year (America/Denver)",
            "",
            "| Local year | Records |",
            "|---|---:|",
        ]
    )
    for year, count in sorted(summary["records_by_local_year"].items()):
        lines.append(f"| {year} | {count:,} |")
    lines.extend(
        [
            "",
            "## Notes",
            "",
            "- Timestamps are converted from the original OpenAQ ISO strings (with UTC offsets) to UTC.",
            "- Local timezone conversion (`America/Denver`) is applied later, during daily aggregation.",
            "- PM2.5 screening categories (`normal` <= 35, `high` 35-100, `extreme` > 100 µg/m³) are "
            "recorded by `src/processing/flag_pm25_quality.py`; high/extreme values are preserved.",
            "- The UTC date range includes a few hours of 1 January 2025 because local New Year's Eve "
            "observations convert to UTC hours on the next calendar day.",
            "",
            "## Output",
            "",
            "- `data/processed/hourly/pm25_historical_hourly.csv`",
            "- `data/quality_reports/pm25_extraction_summary.json`",
            "",
        ]
    )
    if summary["errors"]:
        lines.append("## File errors")
        lines.append("")
        for err in summary["errors"]:
            lines.append(f"- `{err['file']}`: {err['error']}")
        lines.append("")
    return "\n".join(lines)


def main() -> None:
    configure_logging()
    result = extract_pm25_archives()
    logger.info(
        "PM2.5 extraction complete: valid records=%d, duplicates removed=%d",
        result.summary["valid_records"],
        result.summary["totals"]["duplicate_location_timestamp_rows"],
    )


if __name__ == "__main__":
    main()
