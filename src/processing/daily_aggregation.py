
from pathlib import Path

import numpy as np
import pandas as pd


PROJECT_ROOT = Path(__file__).resolve().parents[2]

INPUT_FILE = (
    PROJECT_ROOT
    / "data"
    / "processed"
    / "hourly"
    / "pm25_weather_hourly.csv"
)

OUTPUT_DIR = PROJECT_ROOT / "data" / "processed" / "daily"
OUTPUT_FILE = OUTPUT_DIR / "daily_features.csv"


def circular_mean_degrees(values):
    """Calculate the mean of compass directions correctly."""
    values = values.dropna()

    if values.empty:
        return np.nan

    radians = np.deg2rad(values)

    sin_mean = np.sin(radians).mean()
    cos_mean = np.cos(radians).mean()

    angle = np.rad2deg(np.arctan2(sin_mean, cos_mean))

    return angle % 360


def aggregate_daily():
    print("Starting daily aggregation...")

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    df = pd.read_csv(INPUT_FILE)

    # Convert UTC timestamps to Albuquerque local time
    df["datetime"] = pd.to_datetime(
        df["datetime"],
        utc=True
    )

    df["local_datetime"] = df["datetime"].dt.tz_convert(
        "America/Denver"
    )

    # Extract local calendar date
    df["date"] = df["local_datetime"].dt.date

    # Aggregate hourly records into daily features
    daily = (
        df.groupby(["location_id", "location", "date"])
        .agg(
            pm25_mean=("pm25", "mean"),
            pm25_max=("pm25", "max"),
            pm25_min=("pm25", "min"),
            pm25_std=("pm25", "std"),
            pm25_readings=("pm25", "count"),
            temperature_mean=("temperature_c", "mean"),
            dew_point_mean=("dew_point_c", "mean"),
            pressure_mean=("pressure_hpa", "mean"),
            wind_speed_mean=("wind_speed_ms", "mean"),
            wind_direction_mean_deg=(
                "wind_direction_deg",
                circular_mean_degrees
            ),
        )
        .reset_index()
    )

    daily.to_csv(OUTPUT_FILE, index=False)

    print("\nDaily aggregation completed!")
    print("Daily records:", len(daily))
    print("Saved to:", OUTPUT_FILE)

    print("\nDaily dataset:")
    print(daily.to_string(index=False))


if __name__ == "__main__":
    aggregate_daily()
