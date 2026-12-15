
from pathlib import Path

import boto3
from botocore import UNSIGNED
from botocore.config import Config


PROJECT_ROOT = Path(__file__).resolve().parents[2]

OUTPUT_DIR = PROJECT_ROOT / "data" / "raw" / "openaq"
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

BUCKET_NAME = "openaq-data-archive"

# OpenAQ archive files
DATASETS = {
    "20240502": (
        "records/csv.gz/"
        "locationid=2178/"
        "year=2024/"
        "month=05/"
        "location-2178-20240502.csv.gz"
    ),
    "20240503": (
        "records/csv.gz/"
        "locationid=2178/"
        "year=2024/"
        "month=05/"
        "location-2178-20240503.csv.gz"
    ),
}


def download_openaq_data():
    print("Starting OpenAQ data ingestion...")

    s3 = boto3.client(
        "s3",
        region_name="us-east-1",
        config=Config(signature_version=UNSIGNED)
    )

    for date, s3_key in DATASETS.items():

        output_file = (
            OUTPUT_DIR / f"location-2178-{date}.csv.gz"
        )

        print(f"\nDownloading OpenAQ data for {date}...")

        if output_file.exists():
            print("File already exists. Skipping download.")
            print(f"File: {output_file}")
            continue

        try:
            s3.download_file(
                BUCKET_NAME,
                s3_key,
                str(output_file)
            )

            print("Download completed!")
            print(f"Saved to: {output_file}")
            print(f"File size: {output_file.stat().st_size:,} bytes")

        except Exception as error:
            print(f"Download failed for {date}: {error}")
            raise

    print("\nOpenAQ ingestion completed!")


if __name__ == "__main__":
    download_openaq_data()
