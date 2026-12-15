
import pandas as pd
from pathlib import Path

folder = Path("data/raw/noaa")

files = sorted(
    folder.glob("noaa_72365023050_*.csv")
)

for file in files:
    print("\n" + "=" * 70)
    print("FILE:", file.name)
    print("SIZE:", file.stat().st_size, "bytes")

    try:
        df = pd.read_csv(file)

        print("Rows:", len(df))
        print("Columns:", df.columns.tolist())

        print("\nFirst two records:")
        print(df.head(2).to_string(index=False))

        if "DATE" in df.columns:
            dates = pd.to_datetime(
                df["DATE"],
                errors="coerce"
            )

            print("\nFirst date:", dates.min())
            print("Last date:", dates.max())

    except Exception as error:
        print("ERROR:", error)
