
from pathlib import Path

import pandas as pd


PROJECT_ROOT = Path(__file__).resolve().parents[2]

INPUT_FILE = (
    PROJECT_ROOT
    / "data"
    / "raw"
    / "noaa"
    / "albuquerque_weather_20240503.json"
)

OUTPUT_DIR = PROJECT_ROOT / "data" / "processed" / "hourly"
OUTPUT_FILE = OUTPUT_DIR / "noaa_weather_hourly.csv"


def decode_value(raw_value, missing_code=9999):
    """Decode NOAA numeric values and handle missing-value codes."""
    if pd.isna(raw_value):
        return None

    raw_number = str(raw_value).split(",")[0].strip()

    try:
        number = int(raw_number)
    except ValueError:
        return None

    if abs(number) == missing_code:
        return None

    return number / 10


def decode_wind(raw_value):
    """Decode NOAA wind direction and speed."""
    if pd.isna(raw_value):
        return None, None

    parts = str(raw_value).split(",")

    if len(parts) < 5:
        return None, None

    try:
        direction = int(parts[0])
        speed = int(parts[3])
    except ValueError:
        return None, None

    if direction == 999:
        direction = None

    if speed == 9999:
        speed = None
    else:
        speed = speed / 10

    return direction, speed


def process_noaa():
    print("Starting NOAA weather processing...")

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    # Read raw NOAA JSON data
    df = pd.read_json(INPUT_FILE)

    # Keep FM-15 weather observations
    df = df[df["REPORT_TYPE"] == "FM-15"].copy()

    # Convert timestamps to UTC
    df["datetime"] = pd.to_datetime(
        df["DATE"],
        utc=True
    )

    # Decode temperature and dew point (degrees Celsius)
    df["temperature_c"] = df["TMP"].apply(decode_value)
    df["dew_point_c"] = df["DEW"].apply(decode_value)

    # Decode sea-level pressure (hPa)
    df["pressure_hpa"] = df["SLP"].apply(
        lambda value: decode_value(
            value,
            missing_code=99999
        )
    )

    # Decode wind measurements
    wind_values = df["WND"].apply(decode_wind)

    df["wind_direction_deg"] = wind_values.apply(
        lambda value: value[0]
    )

    df["wind_speed_ms"] = wind_values.apply(
        lambda value: value[1]
    )

    # Select useful columns
    weather = df[
        [
            "STATION",
            "NAME",
            "datetime",
            "REPORT_TYPE",
            "temperature_c",
            "dew_point_c",
            "pressure_hpa",
            "wind_direction_deg",
            "wind_speed_ms",
        ]
    ].copy()

    # Sort observations by timestamp
    weather = weather.sort_values("datetime")

    # Save processed data
    weather.to_csv(OUTPUT_FILE, index=False)

    print("\nNOAA processing completed!")
    print("Records processed:", len(weather))
    print("Saved to:", OUTPUT_FILE)

    print("\nProcessed data:")
    print(weather.head(10).to_string(index=False))

    print("\nMissing values:")
    print(weather.isnull().sum())

    print("\nPressure statistics:")
    print(weather["pressure_hpa"].describe())


if __name__ == "__main__":
    process_noaa()
