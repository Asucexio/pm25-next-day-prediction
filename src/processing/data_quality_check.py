
from pathlib import Path

import pandas as pd


PROJECT_ROOT = Path(__file__).resolve().parents[2]

INPUT_FILE = (
    PROJECT_ROOT
    / "data"
    / "processed"
    / "hourly"
    / "pm25_weather_hourly.csv"
)

REPORT_DIR = PROJECT_ROOT / "data" / "quality_reports"
REPORT_FILE = REPORT_DIR / "hourly_quality_report.txt"


def run_quality_checks():
    print("Starting data quality checks...")

    REPORT_DIR.mkdir(parents=True, exist_ok=True)

    df = pd.read_csv(INPUT_FILE)
    df["datetime"] = pd.to_datetime(df["datetime"], utc=True)

    results = []

    def record_check(name, passed, details):
        status = "PASS" if passed else "WARNING"
        results.append(f"[{status}] {name}: {details}")

    # 1. Check total records
    record_check(
        "Record count",
        len(df) > 0,
        f"{len(df)} records found"
    )

    # 2. Check duplicate timestamps
    duplicates = df["datetime"].duplicated().sum()

    record_check(
        "Duplicate timestamps",
        duplicates == 0,
        f"{duplicates} duplicates found"
    )

    # 3. Check missing values
    missing = df.isnull().sum()

    for column, count in missing.items():
        record_check(
            f"Missing values - {column}",
            count == 0,
            f"{count} missing values"
        )

    # 4. Check negative PM2.5 values
    negative_pm25 = (df["pm25"] < 0).sum()

    record_check(
        "Negative PM2.5 values",
        negative_pm25 == 0,
        f"{negative_pm25} negative values"
    )

    # 5. Check PM2.5 measurement units
    correct_units = df["pm25_units"].eq("µg/m³").all()

    record_check(
        "PM2.5 units",
        correct_units,
        "Expected µg/m³"
    )

    # 6. Check timestamp ordering
    ordered = df["datetime"].is_monotonic_increasing

    record_check(
        "Timestamp ordering",
        ordered,
        "Timestamps are in chronological order"
        if ordered else "Timestamps are not ordered"
    )

    # 7. Check PM2.5 statistics
    results.append("\nPM2.5 statistics:")
    results.append(df["pm25"].describe().to_string())

    # 8. Check weather statistics
    results.append("\nWeather statistics:")
    results.append(
        df[
            [
                "temperature_c",
                "dew_point_c",
                "pressure_hpa",
                "wind_speed_ms",
            ]
        ].describe().to_string()
    )

    # 9. Dataset time range
    results.append("\nDataset information:")
    results.append(f"First timestamp: {df['datetime'].min()}")
    results.append(f"Last timestamp: {df['datetime'].max()}")
    results.append(f"Total columns: {len(df.columns)}")

    report = "\n".join(results)

    REPORT_FILE.write_text(report, encoding="utf-8")

    print("\nQUALITY CHECK RESULTS")
    print("=" * 50)
    print(report)

    print("\nReport saved to:")
    print(REPORT_FILE)


if __name__ == "__main__":
    run_quality_checks()
