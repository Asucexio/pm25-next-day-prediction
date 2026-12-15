
from pathlib import Path
import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[2]

INPUT_FILE = (
    PROJECT_ROOT
    / "data"
    / "processed"
    / "hourly"
    / "pm25_historical_hourly.csv"
)

OUTPUT_FILE = (
    PROJECT_ROOT
    / "data"
    / "processed"
    / "hourly"
    / "pm25_historical_quality_flagged.csv"
)


def main():
    print("Starting PM2.5 quality flagging...")

    df = pd.read_csv(INPUT_FILE)

    # Assign mutually exclusive quality flags.
    df["quality_flag"] = "normal"

    df.loc[df["pm25"] > 35, "quality_flag"] = "high"
    df.loc[df["pm25"] > 100, "quality_flag"] = "extreme"

    # Save a separate dataset.
    df.to_csv(OUTPUT_FILE, index=False)

    print("\nQUALITY FLAG SUMMARY")
    print(df["quality_flag"].value_counts())

    print("\nQUALITY FLAGS BY LOCATION")
    print(
        df.groupby(["location", "quality_flag"])
        .size()
        .unstack(fill_value=0)
    )

    print("\nSaved to:", OUTPUT_FILE)
    print("\nQuality flagging completed!")


if __name__ == "__main__":
    main()
