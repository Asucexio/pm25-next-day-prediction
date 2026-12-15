
from pathlib import Path

import pandas as pd


PROJECT_ROOT = Path(__file__).resolve().parents[2]

DATASETS = {
    "hourly": (
        PROJECT_ROOT / "data" / "processed" / "hourly"
        / "pm25_weather_hourly.csv"
    ),
    "daily": (
        PROJECT_ROOT / "data" / "processed" / "daily"
        / "daily_features.csv"
    ),
}


def save_parquet():
    print("Starting Parquet conversion...\n")

    for dataset_name, csv_file in DATASETS.items():

        if not csv_file.exists():
            raise FileNotFoundError(
                f"CSV file not found: {csv_file}"
            )

        # Read CSV
        df = pd.read_csv(csv_file)

        # Convert timestamp column where applicable
        if "datetime" in df.columns:
            df["datetime"] = pd.to_datetime(
                df["datetime"], utc=True
            )

        # Output Parquet file
        parquet_file = csv_file.with_suffix(".parquet")

        # Save as Parquet
        df.to_parquet(
            parquet_file,
            engine="pyarrow",
            index=False
        )

        # Read back to verify
        verification = pd.read_parquet(parquet_file)

        print(f"{dataset_name.upper()} DATASET")
        print("Records:", len(verification))
        print("Columns:", len(verification.columns))
        print("Parquet file:", parquet_file)
        print("File size:", parquet_file.stat().st_size, "bytes")
        print("Verification: PASSED\n")

    print("Parquet conversion completed!")


if __name__ == "__main__":
    save_parquet()
