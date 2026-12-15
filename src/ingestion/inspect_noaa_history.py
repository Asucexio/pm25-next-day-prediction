
from pathlib import Path
import pandas as pd

DATA_DIR = Path("data/raw/noaa")

WEATHER_COLUMNS = [
    "temperature",
    "dew_point_temperature",
    "station_level_pressure",
    "sea_level_pressure",
    "altimeter",
    "wind_speed",
    "wind_direction",
]

files = sorted(DATA_DIR.glob("GHCNh_USW00023050_*.psv"))

for file in files:
    print("\n" + "=" * 60)
    print("FILE:", file.name)

    # Read only the header first.
    columns = pd.read_csv(file, sep="|", nrows=0).columns.tolist()

    selected = [
        "DATE",
        "STATION",
        "Station_name",
        *[c for c in WEATHER_COLUMNS if c in columns],
    ]

    df = pd.read_csv(
        file,
        sep="|",
        usecols=selected,
        low_memory=False
    )

    df["DATE"] = pd.to_datetime(df["DATE"], errors="coerce")

    print("Total records:", len(df))
    print("First date:", df["DATE"].min())
    print("Last date:", df["DATE"].max())

    print("\nWeather columns:")
    for column in WEATHER_COLUMNS:
        if column in df.columns:
            print(
                f"{column}: "
                f"{df[column].notna().sum()} non-missing values"
            )

    print("\nFirst 5 weather records:")
    print(df.head(5).to_string(index=False))

print("\nWeather column inspection completed!")
