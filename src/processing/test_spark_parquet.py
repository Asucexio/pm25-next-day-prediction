from pathlib import Path
from pyspark.sql import SparkSession

PROJECT_ROOT = Path(__file__).resolve().parents[2]

PARQUET_FILE = (
    PROJECT_ROOT
    / "data"
    / "processed"
    / "hourly"
    / "pm25_weather_hourly.parquet"
)

spark = (
    SparkSession.builder
    .master("local[*]")
    .appName("PM25ParquetVerification")
    .getOrCreate()
)

df = spark.read.parquet(str(PARQUET_FILE))

print("PySpark Parquet verification")
print("Total records:", df.count())
print("Total columns:", len(df.columns))

df.printSchema()
df.show(5, truncate=False)

spark.stop()
