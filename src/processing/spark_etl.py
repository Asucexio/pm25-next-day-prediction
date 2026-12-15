
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


PROJECT_ROOT = Path(__file__).resolve().parents[2]

INPUT_FILE = (
    PROJECT_ROOT
    / "data"
    / "processed"
    / "hourly"
    / "pm25_weather_hourly.parquet"
)

OUTPUT_DIR = (
    PROJECT_ROOT
    / "data"
    / "processed"
    / "daily"
    / "spark_daily_features.parquet"
)


def run_spark_etl():
    spark = (
        SparkSession.builder
        .master("local[*]")
        .appName("PM25-Spark-ETL")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:
        print("\nStarting PySpark ETL pipeline...")

        # 1. Read hourly data
        df = spark.read.parquet(str(INPUT_FILE))

        print("Hourly records:", df.count())

        # 2. Convert UTC timestamps to Albuquerque local time
        df = df.withColumn(
            "local_datetime",
            F.from_utc_timestamp(
                F.col("datetime"),
                "America/Denver"
            )
        )

        # 3. Extract local calendar date
        df = df.withColumn(
            "date",
            F.to_date("local_datetime")
        )

        # 4. Calculate daily features
        daily = df.groupBy(
            "location_id",
            "location",
            "date"
        ).agg(
            F.avg("pm25").alias("pm25_mean"),
            F.max("pm25").alias("pm25_max"),
            F.min("pm25").alias("pm25_min"),
            F.stddev("pm25").alias("pm25_std"),
            F.count("pm25").alias("pm25_readings"),
            F.avg("temperature_c").alias("temperature_mean"),
            F.avg("dew_point_c").alias("dew_point_mean"),
            F.avg("pressure_hpa").alias("pressure_mean"),
            F.avg("wind_speed_ms").alias("wind_speed_mean"),

            F.degrees(
                F.atan2(
                    F.avg(
                        F.sin(F.radians("wind_direction_deg"))
                    ),
                    F.avg(
                        F.cos(F.radians("wind_direction_deg"))
                    )
                )
            ).alias("wind_direction_angle")
        )

        # 5. Normalize circular wind direction to 0–360 degrees
        daily = daily.withColumn(
            "wind_direction_mean_deg",
            (F.col("wind_direction_angle") + 360) % 360
        ).drop("wind_direction_angle")

        # 6. Sort results
        daily = daily.orderBy("date")

        # 7. Display daily results
        print("\nDAILY AGGREGATED FEATURES")
        print("=========================")

        daily.show(truncate=False)

        # 8. Save daily results as Parquet
        daily.write.mode("overwrite").parquet(
            str(OUTPUT_DIR)
        )

        print("Saved Spark daily dataset to:", OUTPUT_DIR)

        # 9. Read back and verify saved data
        verification = spark.read.parquet(str(OUTPUT_DIR))

        print("\nPARQUET VERIFICATION")
        print("====================")
        print("Daily records:", verification.count())
        print("Total columns:", len(verification.columns))

        verification.show(truncate=False)

        print("\nPySpark ETL completed successfully!")

    finally:
        spark.stop()


if __name__ == "__main__":
    run_spark_etl()
