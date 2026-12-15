"""Historical PM2.5 + NOAA weather merging (Week 2, Task B).

Each of the three OpenAQ air-quality locations is matched with the shared
Albuquerque International Airport weather station (USW00023050), which acts
as a nearby weather proxy for all three sites.

Matching strategy
-----------------
For every PM2.5 observation (UTC), the nearest weather observation (UTC) is
selected, with a configurable maximum tolerance (default: 30 minutes).
Weather observations are recorded at irregular minutes (mostly :00 and :52),
so exact timestamp matching would discard most PM2.5 records.  The matched
weather timestamp and the signed time offset are stored on every row so the
match can be audited.  Observations with no weather record inside the
tolerance remain in the dataset with missing weather fields and are counted
as unmatched.  No interpolation or synthetic weather values are created.

Outputs
-------
data/processed/hourly/pm25_weather_historical.csv
data/processed/hourly/pm25_weather_historical.parquet
data/quality_reports/merge_report.md
data/quality_reports/merge_summary.json
data/quality_reports/unmatched_pm25_observations.csv
"""

from __future__ import annotations

import argparse
import logging
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from src.config import (
    DEFAULT_MERGE_DIRECTION,
    DEFAULT_MERGE_TOLERANCE,
    MERGED_HOURLY_CSV,
    MERGED_HOURLY_PARQUET,
    MERGED_OUTPUT_COLUMNS,
    MERGE_REPORT_MD,
    MERGE_SUMMARY_JSON,
    MERGE_UNMATCHED_CSV,
    NOAA_STATION_ID,
    NOAA_STATION_NAME,
    PM25_HOURLY_CSV,
    WEATHER_HOURLY_CSV,
)
from src.logging_config import configure_logging
from src.storage import write_csv, write_csv_and_parquet
from src.utils import write_json

logger = logging.getLogger(__name__)

WEATHER_VALUE_COLUMNS = [
    "temperature_c",
    "dew_point_c",
    "station_pressure_hpa",
    "sea_level_pressure_hpa",
    "altimeter_hpa",
    "wind_speed_ms",
    "wind_direction_deg",
]

WEATHER_MERGE_COLUMNS = [
    "station_id",
    "datetime_utc",
    "temperature_c",
    "dew_point_c",
    "station_pressure_hpa",
    "sea_level_pressure_hpa",
    "altimeter_hpa",
    "wind_speed_ms",
    "wind_direction_deg",
    "wind_direction_status",
    "wind_measurement_code",
]


@dataclass
class MergeResult:
    """Merged hourly dataset, unmatched rows and summary statistics."""

    merged: pd.DataFrame
    unmatched: pd.DataFrame
    summary: dict[str, Any]


def load_pm25(path: Path = PM25_HOURLY_CSV) -> tuple[pd.DataFrame, int]:
    """Load PM2.5 observations, parse UTC timestamps and drop duplicate keys."""
    if not path.exists():
        raise FileNotFoundError(f"PM2.5 input file not found: {path}")
    frame = pd.read_csv(path)
    required = ["location_id", "location", "datetime", "pm25"]
    missing = [c for c in required if c not in frame.columns]
    if missing:
        raise ValueError(f"PM2.5 file {path} is missing required columns: {missing}")

    frame["datetime"] = pd.to_datetime(frame["datetime"], utc=True, errors="coerce")
    invalid_timestamps = int(frame["datetime"].isna().sum())
    if invalid_timestamps:
        logger.warning("Dropping %d PM2.5 rows with invalid timestamps", invalid_timestamps)
        frame = frame.loc[frame["datetime"].notna()].copy()

    frame["location_id"] = pd.to_numeric(frame["location_id"], errors="raise").astype(int)
    frame["pm25"] = pd.to_numeric(frame["pm25"], errors="coerce")
    for column in ("lat", "lon"):
        if column not in frame.columns:
            frame[column] = np.nan
        frame[column] = pd.to_numeric(frame[column], errors="coerce")
    if "pm25_units" not in frame.columns:
        frame["pm25_units"] = "µg/m³"

    before = len(frame)
    frame = frame.sort_values(["location_id", "datetime"], kind="mergesort")
    duplicate_mask = frame.duplicated(subset=["location_id", "datetime"], keep="first")
    duplicate_count = int(duplicate_mask.sum())
    if duplicate_count:
        logger.warning("Dropping %d duplicate (location_id, datetime) PM2.5 rows", duplicate_count)
    frame = frame.loc[~duplicate_mask].reset_index(drop=True)
    logger.info("Loaded %d PM2.5 records (removed %d duplicates)", len(frame), before - len(frame))
    return frame, duplicate_count


def load_weather(path: Path = WEATHER_HOURLY_CSV) -> tuple[pd.DataFrame, int]:
    """Load cleaned NOAA weather observations, parse UTC and dedupe timestamps."""
    if not path.exists():
        raise FileNotFoundError(f"Weather input file not found: {path}")
    frame = pd.read_csv(path)
    missing = [c for c in WEATHER_MERGE_COLUMNS if c not in frame.columns]
    if missing:
        raise ValueError(f"Weather file {path} is missing required columns: {missing}")

    frame = frame[WEATHER_MERGE_COLUMNS].copy()
    frame["datetime_utc"] = pd.to_datetime(frame["datetime_utc"], utc=True, errors="coerce")
    invalid_timestamps = int(frame["datetime_utc"].isna().sum())
    if invalid_timestamps:
        logger.warning("Dropping %d weather rows with invalid timestamps", invalid_timestamps)
        frame = frame.loc[frame["datetime_utc"].notna()].copy()

    for column in WEATHER_VALUE_COLUMNS:
        frame[column] = pd.to_numeric(frame[column], errors="coerce")

    frame = frame.sort_values("datetime_utc", kind="mergesort")
    duplicate_mask = frame["datetime_utc"].duplicated(keep="first")
    duplicate_count = int(duplicate_mask.sum())
    if duplicate_count:
        logger.warning("Dropping %d duplicate weather timestamps", duplicate_count)
    frame = frame.loc[~duplicate_mask].reset_index(drop=True)
    logger.info("Loaded %d weather observations (removed %d duplicates)", len(frame), duplicate_count)
    return frame, duplicate_count


def merge_pm25_weather(
    pm25: pd.DataFrame,
    weather: pd.DataFrame,
    tolerance: str | pd.Timedelta = DEFAULT_MERGE_TOLERANCE,
    direction: str = DEFAULT_MERGE_DIRECTION,
) -> MergeResult:
    """Match each PM2.5 row to the nearest weather row within ``tolerance``."""
    tol = pd.Timedelta(tolerance)
    if tol <= pd.Timedelta(0):
        raise ValueError(f"Merge tolerance must be positive, got {tolerance!r}")
    if direction not in {"nearest", "backward", "forward"}:
        raise ValueError(f"direction must be nearest/backward/forward, got {direction!r}")

    left = pm25.sort_values(["datetime", "location_id"], kind="mergesort").copy()
    right = weather.sort_values("datetime_utc", kind="mergesort").copy()

    # Ensure both join keys are tz-aware UTC.
    left["datetime"] = pd.to_datetime(left["datetime"], utc=True)
    right["datetime_utc"] = pd.to_datetime(right["datetime_utc"], utc=True)

    merged = pd.merge_asof(
        left,
        right,
        left_on="datetime",
        right_on="datetime_utc",
        direction=direction,
        tolerance=tol,
    )

    # Rename the matched weather timestamp for clarity.
    merged = merged.rename(columns={"datetime_utc": "weather_datetime_utc"})
    merged["weather_datetime_utc"] = pd.to_datetime(merged["weather_datetime_utc"], utc=True)
    merged["datetime"] = pd.to_datetime(merged["datetime"], utc=True)

    merged["weather_offset_minutes"] = (
        merged["datetime"] - merged["weather_datetime_utc"]
    ).dt.total_seconds() / 60.0

    # Drop station_id? Keep it internal only; final merged schema does not require it.
    merged = merged.drop(columns=[c for c in ["station_id"] if c in merged.columns])
    merged = merged[MERGED_OUTPUT_COLUMNS]
    merged = merged.sort_values(["location_id", "datetime"], kind="mergesort").reset_index(drop=True)

    unmatched_mask = merged["weather_datetime_utc"].isna()
    matched_mask = ~unmatched_mask
    unmatched = merged.loc[unmatched_mask].copy()

    offset = merged.loc[matched_mask, "weather_offset_minutes"].dropna()
    abs_offset = offset.abs()

    def _offset_bucket_counts(series: pd.Series) -> dict[str, int]:
        return {
            "0_min_exact": int((series == 0).sum()),
            "gt_0_le_5_min": int(((series > 0) & (series <= 5)).sum()),
            "gt_5_le_15_min": int(((series > 5) & (series <= 15)).sum()),
            "gt_15_le_30_min": int(((series > 15) & (series <= 30)).sum()),
            "gt_30_min": int((series > 30).sum()),
        }

    per_location_rows = []
    for location_id, group in merged.groupby("location_id", sort=True):
        group_unmatched = int(group["weather_datetime_utc"].isna().sum())
        per_location_rows.append(
            {
                "location_id": int(location_id),
                "location": str(group["location"].iloc[0]),
                "pm25_records": int(len(group)),
                "matched_records": int(len(group) - group_unmatched),
                "unmatched_records": group_unmatched,
                "unmatched_percent": round(100.0 * group_unmatched / len(group), 3) if len(group) else None,
                "first_datetime_utc": group["datetime"].min().isoformat() if len(group) else None,
                "last_datetime_utc": group["datetime"].max().isoformat() if len(group) else None,
            }
        )

    missing_weather = {}
    matched_count = int(matched_mask.sum())
    for column in WEATHER_VALUE_COLUMNS:
        missing_total = int(merged[column].isna().sum())
        missing_matched = int(merged.loc[matched_mask, column].isna().sum())
        missing_weather[column] = {
            "missing_count": missing_total,
            "missing_percent_all_rows": round(100.0 * missing_total / len(merged), 3) if len(merged) else None,
            "missing_among_matched_count": missing_matched,
            "missing_among_matched_percent": round(100.0 * missing_matched / matched_count, 3) if matched_count else None,
        }

    summary: dict[str, Any] = {
        "weather_station_id": NOAA_STATION_ID,
        "weather_station_name": NOAA_STATION_NAME,
        "weather_station_role": (
            "Shared nearby weather proxy for all three OpenAQ air-quality locations "
            "(Albuquerque International Airport, USW00023050)."
        ),
        "method": {
            "join": "pandas.merge_asof",
            "direction": direction,
            "tolerance": str(tol),
            "tolerance_minutes": float(tol.total_seconds() / 60.0),
            "interpolation": "none (no weather values are invented or interpolated)",
            "key_timezone": "UTC",
        },
        "pm25_input_records": int(len(pm25)),
        "weather_input_records": int(len(weather)),
        "merged_records": int(len(merged)),
        "matched_records": matched_count,
        "unmatched_records": int(unmatched_mask.sum()),
        "unmatched_percent": round(100.0 * int(unmatched_mask.sum()) / len(merged), 3) if len(merged) else None,
        "unmatched_by_location": {
            row["location"]: row["unmatched_records"] for row in per_location_rows
        },
        "offset_minutes": {
            "signed_positive_means_weather_earlier": True,
            "min": float(offset.min()) if len(offset) else None,
            "max": float(offset.max()) if len(offset) else None,
            "mean": float(offset.mean()) if len(offset) else None,
            "median": float(offset.median()) if len(offset) else None,
            "abs_p50": float(abs_offset.quantile(0.50)) if len(abs_offset) else None,
            "abs_p90": float(abs_offset.quantile(0.90)) if len(abs_offset) else None,
            "abs_p95": float(abs_offset.quantile(0.95)) if len(abs_offset) else None,
            "abs_p99": float(abs_offset.quantile(0.99)) if len(abs_offset) else None,
            "abs_max": float(abs_offset.max()) if len(abs_offset) else None,
            "exact_zero_minutes": int((offset == 0).sum()),
            "buckets_abs_minutes": _offset_bucket_counts(abs_offset),
        },
        "per_location": per_location_rows,
        "weather_missing_values": missing_weather,
        "wind_direction_status_among_matched": {
            str(k): int(v)
            for k, v in merged.loc[matched_mask, "wind_direction_status"].value_counts().items()
        },
        "first_datetime_utc": merged["datetime"].min().isoformat() if len(merged) else None,
        "last_datetime_utc": merged["datetime"].max().isoformat() if len(merged) else None,
    }

    logger.info(
        "Merged %d PM2.5 records: matched=%d, unmatched=%d (%.3f%%), tolerance=%s, direction=%s",
        len(merged),
        matched_count,
        int(unmatched_mask.sum()),
        summary["unmatched_percent"] or 0.0,
        tol,
        direction,
    )
    return MergeResult(merged=merged, unmatched=unmatched, summary=summary)


def run_merge(
    pm25_path: Path = PM25_HOURLY_CSV,
    weather_path: Path = WEATHER_HOURLY_CSV,
    output_csv: Path = MERGED_HOURLY_CSV,
    output_parquet: Path = MERGED_HOURLY_PARQUET,
    report_md: Path = MERGE_REPORT_MD,
    summary_json: Path = MERGE_SUMMARY_JSON,
    unmatched_csv: Path = MERGE_UNMATCHED_CSV,
    tolerance: str = DEFAULT_MERGE_TOLERANCE,
    direction: str = DEFAULT_MERGE_DIRECTION,
    write_outputs: bool = True,
) -> MergeResult:
    """Load, merge, and optionally persist the merged hourly dataset."""
    pm25, pm25_duplicates = load_pm25(pm25_path)
    weather, weather_duplicates = load_weather(weather_path)
    result = merge_pm25_weather(pm25, weather, tolerance=tolerance, direction=direction)
    result.summary["pm25_duplicates_removed"] = pm25_duplicates
    result.summary["weather_duplicates_removed"] = weather_duplicates

    if write_outputs:
        write_csv_and_parquet(result.merged, output_csv, output_parquet)
        write_csv(result.unmatched, unmatched_csv)
        write_json(result.summary, summary_json)
        report_md.parent.mkdir(parents=True, exist_ok=True)
        report_md.write_text(render_merge_report(result.summary), encoding="utf-8")
        logger.info("Wrote merge report: %s", report_md)
    return result


def render_merge_report(summary: dict[str, Any]) -> str:
    """Render a Markdown report for the PM2.5/weather merge."""
    method = summary["method"]
    offsets = summary["offset_minutes"]
    lines = [
        "# Historical PM2.5 and NOAA Weather Merge Report",
        "",
        "## Weather station role",
        "",
        f"- Weather station: `{summary['weather_station_id']}` ({summary['weather_station_name']}).",
        f"- {summary['weather_station_role']}",
        "- One shared weather series is merged onto all three air-quality locations; "
        "it is a nearby proxy, not a measurement at each monitoring site.",
        "",
        "## Matching method",
        "",
        f"- Join: `{method['join']}` on UTC timestamps.",
        f"- Direction: `{method['direction']}` (nearest weather observation in either direction).",
        f"- Tolerance: **{method['tolerance_minutes']:.0f} minutes** (`{method['tolerance']}`), configurable via `--tolerance`.",
        f"- Interpolation: {method['interpolation']}.",
        "- The matched weather timestamp (`weather_datetime_utc`) and signed offset "
        "(`weather_offset_minutes`; positive = weather observation is earlier than PM2.5) "
        "are stored on every matched row.",
        "- Unmatched PM2.5 observations are kept with missing weather fields and listed in "
        "`data/quality_reports/unmatched_pm25_observations.csv`.",
        "",
        "## Record counts",
        "",
        "| Item | Records |",
        "|---|---:|",
        f"| PM2.5 input records | {summary['pm25_input_records']:,} |",
        f"| PM2.5 duplicates removed | {summary.get('pm25_duplicates_removed', 0):,} |",
        f"| Weather input observations | {summary['weather_input_records']:,} |",
        f"| Weather duplicates removed | {summary.get('weather_duplicates_removed', 0):,} |",
        f"| Merged output records | {summary['merged_records']:,} |",
        f"| Matched PM2.5 observations | {summary['matched_records']:,} |",
        f"| Unmatched PM2.5 observations | {summary['unmatched_records']:,} ({_fmt(summary['unmatched_percent'])}%) |",
        "",
        "## Per-location results",
        "",
        "| Location ID | Location | PM2.5 records | Matched | Unmatched | Unmatched % |",
        "|---:|---|---:|---:|---:|---:|",
    ]
    for row in summary["per_location"]:
        lines.append(
            f"| {row['location_id']} | {row['location']} | {row['pm25_records']:,} | "
            f"{row['matched_records']:,} | {row['unmatched_records']:,} | {_fmt(row['unmatched_percent'])} |"
        )
    lines.extend(
        [
            "",
            "## Weather time offsets",
            "",
            "| Statistic | Minutes |",
            "|---|---:|",
            f"| Signed min | {_fmt(offsets['min'], 2)} |",
            f"| Signed max | {_fmt(offsets['max'], 2)} |",
            f"| Signed mean | {_fmt(offsets['mean'], 2)} |",
            f"| Signed median | {_fmt(offsets['median'], 2)} |",
            f"| Absolute p50 | {_fmt(offsets['abs_p50'], 2)} |",
            f"| Absolute p90 | {_fmt(offsets['abs_p90'], 2)} |",
            f"| Absolute p95 | {_fmt(offsets['abs_p95'], 2)} |",
            f"| Absolute p99 | {_fmt(offsets['abs_p99'], 2)} |",
            f"| Absolute max | {_fmt(offsets['abs_max'], 2)} |",
            "",
            "Absolute offset distribution:",
            "",
            "| Bucket | Records |",
            "|---|---:|",
            f"| Exact 0 min | {offsets['buckets_abs_minutes']['0_min_exact']:,} |",
            f"| > 0 to 5 min | {offsets['buckets_abs_minutes']['gt_0_le_5_min']:,} |",
            f"| > 5 to 15 min | {offsets['buckets_abs_minutes']['gt_5_le_15_min']:,} |",
            f"| > 15 to 30 min | {offsets['buckets_abs_minutes']['gt_15_le_30_min']:,} |",
            f"| > 30 min | {offsets['buckets_abs_minutes']['gt_30_min']:,} |",
            "",
            "## Missing weather variables after merge",
            "",
            "| Variable | Missing (all rows) | % of all rows | Missing among matched | % of matched |",
            "|---|---:|---:|---:|---:|",
        ]
    )
    for column, info in summary["weather_missing_values"].items():
        lines.append(
            f"| `{column}` | {info['missing_count']:,} | {_fmt(info['missing_percent_all_rows'])} | "
            f"{info['missing_among_matched_count']:,} | {_fmt(info['missing_among_matched_percent'])} |"
        )
    lines.extend(
        [
            "",
            "Missing weather values arise from NOAA blank fields, excluded suspect values, "
            "and invalid wind directions (999 / calm / variable). No values were interpolated.",
            "",
            "## Outputs",
            "",
            "- `data/processed/hourly/pm25_weather_historical.csv`",
            "- `data/processed/hourly/pm25_weather_historical.parquet`",
            "- `data/quality_reports/merge_summary.json`",
            "- `data/quality_reports/unmatched_pm25_observations.csv`",
            "",
        ]
    )
    return "\n".join(lines)


def _fmt(value: Any, digits: int = 2) -> str:
    if value is None:
        return "n/a"
    if isinstance(value, float):
        return f"{value:.{digits}f}"
    return str(value)


def main() -> None:
    parser = argparse.ArgumentParser(description="Merge historical PM2.5 and NOAA weather observations.")
    parser.add_argument(
        "--tolerance",
        default=DEFAULT_MERGE_TOLERANCE,
        help="Maximum allowed time difference for matching (pandas Timedelta string, default 30min).",
    )
    parser.add_argument(
        "--direction",
        default=DEFAULT_MERGE_DIRECTION,
        choices=["nearest", "backward", "forward"],
        help="merge_asof direction (default nearest).",
    )
    args = parser.parse_args()

    configure_logging()
    result = run_merge(tolerance=args.tolerance, direction=args.direction)
    logger.info("Merge complete: merged=%d, matched=%d", len(result.merged), result.summary["matched_records"])


if __name__ == "__main__":
    main()
