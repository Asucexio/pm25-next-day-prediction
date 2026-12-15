
from pathlib import Path
import json

import requests


PROJECT_ROOT = Path(__file__).resolve().parents[2]

OUTPUT_DIR = PROJECT_ROOT / "data" / "raw" / "noaa"
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

OUTPUT_FILE = OUTPUT_DIR / "albuquerque_weather_20240503.json"

API_URL = "https://www.ncei.noaa.gov/access/services/data/v1"

PARAMETERS = {
    "dataset": "global-hourly",
    "stations": "72365023050",
    "startDate": "2024-05-03",
    "endDate": "2024-05-04",
    "format": "json",
}


def download_noaa_data():
    print("Starting NOAA weather ingestion...")

    response = requests.get(
        API_URL,
        params=PARAMETERS,
        timeout=60
    )

    print("HTTP status:", response.status_code)
    response.raise_for_status()

    weather_data = response.json()

    if not isinstance(weather_data, list):
        raise ValueError(
            f"Unexpected NOAA response: {weather_data}"
        )

    if not weather_data:
        raise ValueError("NOAA returned no weather records.")

    with open(OUTPUT_FILE, "w", encoding="utf-8") as file:
        json.dump(weather_data, file, indent=2)

    print("NOAA download completed!")
    print("Records received:", len(weather_data))
    print("Saved to:", OUTPUT_FILE)
    print("\nFirst record:")
    print(json.dumps(weather_data[0], indent=2))


if __name__ == "__main__":
    download_noaa_data()
