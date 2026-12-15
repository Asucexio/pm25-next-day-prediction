
import boto3
from botocore import UNSIGNED
from botocore.config import Config


BUCKET_NAME = "openaq-data-archive"

LOCATIONS = {
    "South Valley": 815,
    "Jefferson": 827,
    "Del Norte": 2178,
}

YEARS = [2022, 2023, 2024]


def check_historical_coverage():
    s3 = boto3.client(
        "s3",
        region_name="us-east-1",
        config=Config(signature_version=UNSIGNED),
    )

    paginator = s3.get_paginator("list_objects_v2")

    print("OPENAQ HISTORICAL DATA COVERAGE")
    print("=" * 65)

    for name, location_id in LOCATIONS.items():
        print(f"\nLOCATION: {name} (ID: {location_id})")
        print("-" * 65)

        for year in YEARS:
            prefix = (
                f"records/csv.gz/locationid={location_id}/"
                f"year={year}/"
            )

            monthly_counts = {month: 0 for month in range(1, 13)}
            total_size = 0

            for page in paginator.paginate(
                Bucket=BUCKET_NAME,
                Prefix=prefix,
            ):
                for obj in page.get("Contents", []):
                    key = obj["Key"]

                    if not key.endswith(".csv.gz"):
                        continue

                    month_part = key.split("/month=")[-1].split("/")[0]

                    if month_part.isdigit():
                        month = int(month_part)

                        if month in monthly_counts:
                            monthly_counts[month] += 1
                            total_size += obj["Size"]

            available = [
                f"{month:02d}"
                for month, count in monthly_counts.items()
                if count > 0
            ]

            missing = [
                f"{month:02d}"
                for month, count in monthly_counts.items()
                if count == 0
            ]

            total_files = sum(monthly_counts.values())

            print(f"\nYear: {year}")
            print(f"Available daily files: {total_files}")
            print(f"Available months: {', '.join(available) or 'None'}")
            print(f"Missing months: {', '.join(missing) or 'None'}")
            print(f"Archive size: {total_size / 1024 / 1024:.2f} MB")

    print("\nHistorical coverage check completed!")


if __name__ == "__main__":
    check_historical_coverage()
