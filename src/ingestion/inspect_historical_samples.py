
import boto3
import gzip
import pandas as pd
from io import BytesIO
from botocore import UNSIGNED
from botocore.config import Config


BUCKET = "openaq-data-archive"

LOCATIONS = {
    "South Valley": 815,
    "Jefferson": 827,
    "Del Norte": 2178,
}

DATE = "20240503"


def inspect_samples():
    s3 = boto3.client(
        "s3",
        region_name="us-east-1",
        config=Config(signature_version=UNSIGNED),
    )

    for name, location_id in LOCATIONS.items():
        key = (
            f"records/csv.gz/locationid={location_id}/"
            f"year=2024/month=05/"
            f"location-{location_id}-{DATE}.csv.gz"
        )

        print("\n" + "=" * 60)
        print(f"{name} | Location ID: {location_id}")
        print("=" * 60)

        try:
            response = s3.get_object(
                Bucket=BUCKET,
                Key=key,
            )

            content = gzip.decompress(
                response["Body"].read()
            )

            df = pd.read_csv(BytesIO(content))

            print("Total records:", len(df))
            print("\nMeasurements by parameter:")
            print(df["parameter"].value_counts().to_string())

            pm25 = df[
                df["parameter"].str.lower().isin(["pm25", "pm2.5"])
            ]

            print("\nPM2.5 records:", len(pm25))

            if not pm25.empty:
                print(
                    "First timestamp:",
                    pm25["datetime"].min()
                )
                print(
                    "Last timestamp:",
                    pm25["datetime"].max()
                )

        except Exception as error:
            print("Could not inspect archive:", error)


if __name__ == "__main__":
    inspect_samples()
