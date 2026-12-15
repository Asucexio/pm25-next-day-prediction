
from pathlib import Path

import pandas as pd


PROJECT_ROOT = Path(__file__).resolve().parents[2]

INPUT_DIR = PROJECT_ROOT / "data" / "raw" / "openaq"
OUTPUT_DIR = PROJECT_ROOT / "data" / "processed" / "hourly"

OUTPUT_FILE = OUTPUT_DIR / "pm25_historical_hourly.csv"

TARGET_LOCATIONS = {
    815: "South Valley",
    827: "Jefferson",
    2178: "Del Norte",
}


def extract_historical_pm25():
    print("Starting historical PM2.5 extraction...")

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    files = sorted(INPUT_DIR.glob("location-*.csv.gz"))

    print("Raw archive files found:", len(files))

    frames = []

    for index, file in enumerate(files, start=1):

        try:
            df = pd.read_csv(file)

            if "location_id" not in df.columns:
                continue

            df["location_id"] = pd.to_numeric(
                df["location_id"],
                errors="coerce"
            )

            df = df[
                df["location_id"].isin(TARGET_LOCATIONS)
            ]

            if df.empty:
                continue

            df = df[
                df["parameter"].astype(str).str.lower().isin(
                    ["pm25", "pm2.5"]
                )
            ].copy()

            if df.empty:
                continue

            df["datetime"] = pd.to_datetime(
                df["datetime"],
                utc=True,
                errors="coerce"
            )

            df["value"] = pd.to_numeric(
                df["value"],
                errors="coerce"
            )

            df = df.dropna(
                subset=["datetime", "value"]
            )

            df["location"] = df["location_id"].map(
                TARGET_LOCATIONS
            )

            df = df[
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

            df = df.rename(
                columns={
                    "value": "pm25",
                    "units": "pm25_units",
                }
            )

            frames.append(df)

        except Exception as error:
            print(f"Error processing {file.name}: {error}")

        if index % 250 == 0:
            print(f"Processed {index}/{len(files)} files...")

    if not frames:
        print("ERROR: No PM2.5 records found.")
        return

    historical = pd.concat(
        frames,
        ignore_index=True
    )

    historical = historical.sort_values(
        ["location_id", "datetime"]
    )

    historical.to_csv(
        OUTPUT_FILE,
        index=False
    )

    print("\nHISTORICAL EXTRACTION SUMMARY")
    print("=" * 60)

    print("Total PM2.5 records:", len(historical))
    print("Unique locations:", historical["location_id"].nunique())
    print("Unique timestamps:", historical["datetime"].nunique())

    print("\nRecords by location:")
    print(
        historical.groupby("location")["pm25"]
        .count()
        .to_string()
    )

    print("\nRecords by location and year:")
    historical["year"] = historical["datetime"].dt.year

    print(
        historical.groupby(
            ["location", "year"]
        )["pm25"].count().to_string()
    )

    print("\nDate range:")
    print("First:", historical["datetime"].min())
    print("Last:", historical["datetime"].max())

    print("\nDuplicate location timestamps:")

    duplicates = historical.duplicated(
        subset=["location_id", "datetime"]
    ).sum()

    print(duplicates)

    print("\nSaved to:", OUTPUT_FILE)
    print("\nHistorical PM2.5 extraction completed!")


if __name__ == "__main__":
    extract_historical_pm25()
