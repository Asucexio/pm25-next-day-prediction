
import os
from pathlib import Path

import requests
from dotenv import load_dotenv


PROJECT_ROOT = Path(__file__).resolve().parents[2]

load_dotenv(PROJECT_ROOT / ".env")

API_KEY = os.getenv("OPENAQ_API_KEY")

API_URL = "https://api.openaq.org/v3/locations"

# Albuquerque geographic bounding box:
# min longitude, min latitude, max longitude, max latitude
PARAMS = {
    "bbox": "-106.75,34.95,-106.45,35.25",
    "limit": 100,
    "page": 1,
}


def discover_locations():
    if not API_KEY:
        print("ERROR: OPENAQ_API_KEY was not found.")
        print("Check your .env file.")
        return

    print("Connecting to OpenAQ API...")

    headers = {"X-API-Key": API_KEY}

    try:
        response = requests.get(
            API_URL,
            headers=headers,
            params=PARAMS,
            timeout=30,
        )

        if response.status_code == 401:
            print("ERROR: Invalid API key.")
            return

        response.raise_for_status()

        data = response.json()
        locations = data.get("results", [])

        print("\nAPI connection successful!")
        print("Locations found:", len(locations))

        print("\nALBUQUERQUE PM2.5 MONITORING LOCATIONS")
        print("=" * 65)

        for location in locations:
            sensors = location.get("sensors", [])

            pm25_sensors = [
                sensor
                for sensor in sensors
                if sensor.get("parameter", {}).get("name", "").lower()
                in ("pm25", "pm2.5")
            ]

            if not pm25_sensors:
                continue

            coordinates = location.get("coordinates", {})

            first = location.get("datetimeFirst") or {}
            last = location.get("datetimeLast") or {}

            print(f"\nLocation: {location.get('name')}")
            print(f"Location ID: {location.get('id')}")
            print(
                f"Coordinates: "
                f"{coordinates.get('latitude')}, "
                f"{coordinates.get('longitude')}"
            )
            print(f"First measurement: {first.get('utc')}")
            print(f"Last measurement: {last.get('utc')}")

            print("PM2.5 sensors:")

            for sensor in pm25_sensors:
                print(
                    f"  Sensor ID: {sensor.get('id')} | "
                    f"Units: {sensor.get('parameter', {}).get('units')}"
                )

        print("\nDiscovery completed!")

    except requests.exceptions.RequestException as error:
        print("API request failed:", error)


if __name__ == "__main__":
    discover_locations()

