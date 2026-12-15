
from pathlib import Path
import pandas as pd

DATA_DIR = Path("data/raw/noaa")

WEATHER_COLUMNS = [
    "temperature",
    "dew_point_temperature",
    "station_level_pressure",
    "sea_level_pressure",
    "wind_speed",
    "wind_direction",
]

files = sorted(DATA_DIR.glob("GHCNh_USW00023050_*.psv"))

for file in files:
    print("\n" + "=" * 55)
    print("FILE:", file.name)

    headers = pd.read_csv(file, sep="|", nrows=0).columns.tolist()

    weather = [c for c in WEATHER_COLUMNS if c in headers]
    quality = [
        c for c in headers
        if "Quality_Code" in c
        and any(name in c for name in WEATHER_COLUMNS)
    ]

    selected = ["DATE", *weather, *quality]

    df = pd.read_csv(
        file,
        sep="|",
        usecols=selected,
        low_memory=False
    )

    df["DATE"] = pd.to_datetime(df["DATE"], errors="coerce")
    df = df.sort_values("DATE")

    print("Records:", len(df))
    print("Date range:", df["DATE"].min(), "to", df["DATE"].max())
    print("Duplicate timestamps:", df["DATE"].duplicated().sum())

    intervals = df["DATE"].diff().dt.total_seconds().div(60)

    print("\nObservation intervals (minutes):")
    print(intervals.value_counts().head(8).to_string())

    print("\nMissing values:")
    print(df[weather].isna().sum().to_string())

    print("\nSuspicious wind directions (999):")
    if "wind_direction" in df.columns:
        print((df["wind_direction"] == 999).sum())

    print("\nQuality-code columns:")
    if quality:
        for column in quality:
            print(f"\n{column}:")
            print(
                df[column]
                .fillna("(blank)")
                .astype(str)
                .value_counts()
                .head(8)
                .to_string()
            )
    else:
        print("No matching quality-code columns found.")

print("\nNOAA quality inspection completed!")
