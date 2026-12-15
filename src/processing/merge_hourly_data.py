
from pathlib import Path

import pandas as pd


PROJECT_ROOT = Path(__file__).resolve().parents[2]

POLLUTION_FILE = (
    PROJECT_ROOT
    / "data"
    / "processed"
    / "hourly"
    / "pm25_hourly.csv"
)

WEATHER_FILE = (
    PROJECT_ROOT
    / "data"
    / "processed"
    / "hourly"
    / "noaa_weather_hourly.csv"
)

OUTPUT_FILE = (
    PROJECT_ROOT
    / "data"
    / "processed"
    / "hourly"
    / "pm25_weather_hourly.csv"
)


def merge_hourly_data():
    print("Starting hourly data merging...")

    # Load processed datasets
    pm25 = pd.read_csv(POLLUTION_FILE)
    weather = pd.read_csv(WEATHER_FILE)

    # Convert timestamps to UTC
    pm25["datetime"] = pd.to_datetime(
        pm25["datetime"], utc=True
    )

    weather["datetime"] = pd.to_datetime(
        weather["datetime"], utc=True
    )

    # Sort both datasets by timestamp
    pm25 = pm25.sort_values("datetime")
    weather = weather.sort_values("datetime")

    # Match each PM2.5 measurement with the closest
    # previous weather observation within 30 minutes.
    merged = pd.merge_asof(
        pm25,
        weather,
        on="datetime",
        direction="backward",
        tolerance=pd.Timedelta("30min"),
    )

    # Save merged dataset
    merged.to_csv(OUTPUT_FILE, index=False)

    print("\nHourly merging completed!")
    print("PM2.5 records:", len(pm25))
    print("Weather records:", len(weather))
    print("Merged records:", len(merged))
    print("Saved to:", OUTPUT_FILE)

    print("\nMerged dataset preview:")
    print(merged.head(10).to_string(index=False))

    print("\nMissing values:")
    print(merged.isnull().sum())


if __name__ == "__main__":
    merge_hourly_data()
