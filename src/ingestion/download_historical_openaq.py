
from pathlib import Path

import boto3
from botocore import UNSIGNED
from botocore.config import Config


PROJECT_ROOT = Path(__file__).resolve().parents[2]

OUTPUT_DIR = PROJECT_ROOT / "data" / "raw" / "openaq"
BUCKET_NAME = "openaq-data-archive"

LOCATIONS = {
    "South Valley": 815,
    "Jefferson": 827,
    "Del Norte": 2178,
}

YEARS = [2022, 2023, 2024]


def download_historical_data():
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    s3 = boto3.client(
        "s3",
        region_name="us-east-1",
        config=Config(signature_version=UNSIGNED),
    )

    paginator = s3.get_paginator("list_objects_v2")

    downloaded = 0
    skipped = 0
    failed = 0

    print("Starting historical OpenAQ ingestion...")
    print("Locations:", len(LOCATIONS))
    print("Years:", YEARS)

    for name, location_id in LOCATIONS.items():

        print(f"\n{'=' * 60}")
        print(f"LOCATION: {name} (ID: {location_id})")
        print("=" * 60)

        for year in YEARS:

            prefix = (
                f"records/csv.gz/locationid={location_id}/"
                f"year={year}/"
            )

            print(f"\nProcessing year {year}...")

            for page in paginator.paginate(
                Bucket=BUCKET_NAME,
                Prefix=prefix,
            ):
                for obj in page.get("Contents", []):

                    s3_key = obj["Key"]

                    if not s3_key.endswith(".csv.gz"):
                        continue

                    filename = s3_key.split("/")[-1]
                    output_file = OUTPUT_DIR / filename

                    if output_file.exists():
                        skipped += 1
                        continue

                    try:
                        s3.download_file(
                            BUCKET_NAME,
                            s3_key,
                            str(output_file),
                        )

                        downloaded += 1

                    except Exception as error:
                        failed += 1
                        print(f"FAILED: {filename}")
                        print(error)

            print(
                f"Year {year} finished | "
                f"Downloaded: {downloaded} | "
                f"Skipped: {skipped} | "
                f"Failed: {failed}"
            )

    print("\n" + "=" * 60)
    print("HISTORICAL INGESTION SUMMARY")
    print("=" * 60)
    print("New files downloaded:", downloaded)
    print("Existing files skipped:", skipped)
    print("Failed downloads:", failed)
    print("Raw data directory:", OUTPUT_DIR)

    if failed:
        print("\nSome downloads failed. Review the errors above.")
    else:
        print("\nHistorical ingestion completed successfully!")


if __name__ == "__main__":
    download_historical_data()
