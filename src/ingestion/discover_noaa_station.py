
from pathlib import Path

import pandas as pd
import requests

PROJECT_ROOT = Path(__file__).resolve().parents[2]

OUTPUT_DIR = PROJECT_ROOT / "data" / "raw" / "noaa"
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

URL = (
    "https://www.ncei.noaa.gov/oa/"
    "global-historical-climatology-network/"
    "hourly/doc/ghcnh-station-list.csv"
)


def main():
    print("Downloading NOAA GHCNh station list...")

    response = requests.get(URL, timeout=60)
    response.raise_for_status()

    station_file = OUTPUT_DIR / "ghcnh_station_list.csv"
    station_file.write_bytes(response.content)

    stations = pd.read_csv(station_file)

    print("\nAvailable columns:")
    print(stations.columns.tolist())

    # Albuquerque area
    nearby = stations[
        stations["LATITUDE"].between(34.9, 35.3)
        & stations["LONGITUDE"].between(-106.8, -106.4)
    ].copy()

    print("\nNOAA STATIONS NEAR ALBUQUERQUE")
    print("=" * 70)

    columns = [
        col for col in [
            "GHCN_ID",
            "NAME",
            "LATITUDE",
            "LONGITUDE",
            "ELEVATION",
            "STATE",
            "ICAO",
        ]
        if col in nearby.columns
    ]

    print(
        nearby[columns]
        .sort_values("NAME")
        .to_string(index=False)
    )

    print("\nTotal nearby stations:", len(nearby))
    print("\nStation discovery completed!")


if __name__ == "__main__":
    main()
