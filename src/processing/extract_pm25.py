
from pathlib import Path

import pandas as pd


PROJECT_ROOT = Path(__file__).resolve().parents[2]

INPUT_FILES = [
    PROJECT_ROOT / "data" / "raw" / "openaq" / "location-2178-20240502.csv.gz",
    PROJECT_ROOT / "data" / "raw" / "openaq" / "location-2178-20240503.csv.gz",
]

OUTPUT_DIR = PROJECT_ROOT / "data" / "processed" / "hourly"
OUTPUT_FILE = OUTPUT_DIR / "pm25_hourly.csv"

TARGET_DATE = "2024-05-03"
LOCAL_TIMEZONE = "America/Denver"


def extract_pm25():
    print("Starting PM2.5 extraction...")

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    # Read and combine the original raw files
    frames = [pd.read_csv(file) for file in INPUT_FILES]
    df = pd.concat(frames, ignore_index=True)

    # Keep PM2.5 measurements
    pm25 = df[df["parameter"] == "pm25"].copy()

    # Convert timestamps to UTC
    pm25["datetime"] = pd.to_datetime(
        pm25["datetime"],
        utc=True
    )

    # Identify the local calendar date
    local_datetime = pm25["datetime"].dt.tz_convert(
        LOCAL_TIMEZONE
    )

    pm25 = pm25[
        local_datetime.dt.strftime("%Y-%m-%d") == TARGET_DATE
    ].copy()

    # Select relevant columns
    pm25 = pm25[
        [
            "location_id",
            "location",
            "datetime",
            "lat",
            "lon",
            "value",
            "units",
        ]
    ]

    # Rename columns
    pm25 = pm25.rename(
        columns={
            "value": "pm25",
            "units": "pm25_units",
        }
    )

    # Sort measurements
    pm25 = pm25.sort_values("datetime")

    # Save processed data
    pm25.to_csv(OUTPUT_FILE, index=False)

    print("\nPM2.5 extraction completed!")
    print("Records extracted:", len(pm25))
    print("Target local date:", TARGET_DATE)
    print("Saved to:", OUTPUT_FILE)

    print("\nFirst timestamp:", pm25["datetime"].min())
    print("Last timestamp:", pm25["datetime"].max())

    print("\nRecords:")
    print(pm25[["datetime", "pm25"]].to_string(index=False))


if __name__ == "__main__":
    extract_pm25()
