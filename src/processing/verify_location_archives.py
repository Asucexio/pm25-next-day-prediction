
from botocore import UNSIGNED
from botocore.config import Config
import boto3


BUCKET_NAME = "openaq-data-archive"

LOCATIONS = {
    "South Valley": 815,
    "Jefferson": 827,
    "Del Norte": 2178,
}

DATES = ["20240503", "20240504"]


def verify_archives():
    s3 = boto3.client(
        "s3",
        region_name="us-east-1",
        config=Config(signature_version=UNSIGNED),
    )

    print("Checking OpenAQ historical archives...\n")

    for name, location_id in LOCATIONS.items():
        print(f"\n{name} (Location ID: {location_id})")

        for date in DATES:
            year = date[:4]
            month = date[4:6]

            key = (
                f"records/csv.gz/locationid={location_id}/"
                f"year={year}/month={month}/"
                f"location-{location_id}-{date}.csv.gz"
            )

            try:
                result = s3.head_object(
                    Bucket=BUCKET_NAME,
                    Key=key,
                )

                print(
                    f"  {date}: AVAILABLE "
                    f"({result['ContentLength']:,} bytes)"
                )

            except Exception as error:
                code = getattr(
                    error, "response", {}
                ).get("Error", {}).get("Code", "Unknown")

                print(f"  {date}: NOT VERIFIED ({code})")


if __name__ == "__main__":
    verify_archives()

