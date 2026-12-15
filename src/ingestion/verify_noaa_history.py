
from pathlib import Path

import pandas as pd
import requests

PROJECT_ROOT = Path(__file__).resolve().parents[2]

OUTPUT_DIR = PROJECT_ROOT / "data" / "raw" / "noaa"
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

STATION_ID = "USW00023050"
YEARS = [2022, 2023, 2024]

BASE_URL = (
    "https://www.ncei.noaa.gov/oa/"
    "global-historical-climatology-network/"
    "hourly/access/by-year"
)


def main():
    print("Downloading NOAA GHCNh historical data...")

    for year in YEARS:
        filename = f"GHCNh_{STATION_ID}_{year}.psv"

        url = (
            f"{BASE_URL}/{year}/psv/{filename}"
        )

        print(f"\nChecking year: {year}")

        try:
            response = requests.get(
                url,
                timeout=120
            )

            print("HTTP status:", response.status_code)

            response.raise_for_status()

            if not response.content:
                print("ERROR: Empty response.")
                continue

            file_path = OUTPUT_DIR / filename

            file_path.write_bytes(response.content)

            # GHCNh files use pipe-separated values.
            sample = pd.read_csv(
                file_path,
                sep="|",
                nrows=5
            )

            print("Downloaded:", filename)
            print("File size:", file_path.stat().st_size)
            print("Columns:", sample.columns.tolist())
            print("\nSample records:")
            print(sample.head(2).to_string(index=False))

        except Exception as error:
            print(f"ERROR for {year}: {error}")

    print("\nNOAA historical download check completed.")


if __name__ == "__main__":
    main()
