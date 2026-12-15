"""PM2.5 screening categories (normal / high / extreme).

High and extreme PM2.5 values are real observations and are **preserved**;
this module only adds a descriptive ``quality_flag`` column for screening:

* ``normal``  : pm25 <= 35 µg/m³
* ``high``    : 35 < pm25 <= 100 µg/m³
* ``extreme`` : pm25 > 100 µg/m³

These categories are not official sensor-validity certifications.

Output
------
data/processed/hourly/pm25_historical_quality_flagged.csv
"""

from __future__ import annotations

import logging
from pathlib import Path

import pandas as pd

from src.config import (
    PM25_EXPECTED_UNITS,
    PM25_FLAGGED_CSV,
    PM25_HOURLY_CSV,
    PM25_SCREEN_EXTREME,
    PM25_SCREEN_HIGH,
)
from src.logging_config import configure_logging
from src.storage import write_csv

logger = logging.getLogger(__name__)


def flag_pm25_quality(
    input_csv: Path = PM25_HOURLY_CSV,
    output_csv: Path = PM25_FLAGGED_CSV,
    write_output: bool = True,
) -> pd.DataFrame:
    """Add mutually exclusive screening flags to historical PM2.5 records."""
    if not input_csv.exists():
        raise FileNotFoundError(f"PM2.5 input file not found: {input_csv}")

    frame = pd.read_csv(input_csv)
    required = ["location_id", "location", "datetime", "pm25"]
    missing = [column for column in required if column not in frame.columns]
    if missing:
        raise ValueError(f"PM2.5 file {input_csv} is missing required columns: {missing}")

    frame["pm25"] = pd.to_numeric(frame["pm25"], errors="coerce")
    if frame["pm25"].isna().any():
        raise ValueError(
            f"PM2.5 file {input_csv} contains {int(frame['pm25'].isna().sum())} missing/unparseable values"
        )
    if "pm25_units" in frame.columns:
        unexpected = ~frame["pm25_units"].astype(str).eq(PM25_EXPECTED_UNITS)
        if unexpected.any():
            raise ValueError(
                f"PM2.5 file {input_csv} contains unexpected units: "
                f"{sorted(frame.loc[unexpected, 'pm25_units'].astype(str).unique().tolist())}"
            )

    frame["quality_flag"] = "normal"
    frame.loc[frame["pm25"] > PM25_SCREEN_HIGH, "quality_flag"] = "high"
    frame.loc[frame["pm25"] > PM25_SCREEN_EXTREME, "quality_flag"] = "extreme"

    counts = frame["quality_flag"].value_counts().to_dict()
    logger.info(
        "PM2.5 screening complete: total=%d normal=%d high=%d extreme=%d (all values preserved)",
        len(frame),
        counts.get("normal", 0),
        counts.get("high", 0),
        counts.get("extreme", 0),
    )
    for location, group in frame.groupby("location", sort=True):
        location_counts = group["quality_flag"].value_counts().to_dict()
        logger.info(
            "  %s: normal=%d high=%d extreme=%d",
            location,
            location_counts.get("normal", 0),
            location_counts.get("high", 0),
            location_counts.get("extreme", 0),
        )

    if write_output:
        write_csv(frame, output_csv)
    return frame


def main() -> None:
    configure_logging()
    flag_pm25_quality()


if __name__ == "__main__":
    main()
