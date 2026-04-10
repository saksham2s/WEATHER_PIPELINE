import os
import glob
from datetime import datetime

# ── Hadoop fix for Windows ──────────────────────────────────────
os.environ["HADOOP_HOME"] = "C:\\hadoop"
os.environ["PATH"] += ";C:\\hadoop\\bin"

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, when, round as spark_round,
    to_timestamp, to_date, hour,
    current_timestamp, lit
)

# ── Spark session ───────────────────────────────────────────────
spark = SparkSession.builder \
    .appName("WeatherTransform") \
    .master("local[*]") \
    .config("spark.sql.shuffle.partitions", "4") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

# ── Transform logic ─────────────────────────────────────────────
def transform(input_path):
    print("\n" + "="*55)
    print("STEP 2 — TRANSFORM")
    print("="*55)

    # Read raw JSON — multiLine because it's a JSON array
    df_raw = spark.read \
        .option("multiLine", True) \
        .json(input_path)

    print(f"  Raw schema:")
    df_raw.printSchema()
    raw_count = df_raw.count()
    print(f"  Raw records loaded : {raw_count}")

    # ── Data quality filter ─────────────────────────────────────
    # Each condition wrapped in its own parentheses — fixes the bool error
    df_clean = df_raw.filter(
        (col("temperature_c").isNotNull())      &
        (col("humidity_pct").between(0, 100))   &
        (col("wind_speed_kmh") >= 0)            &
        (col("precipitation_mm") >= 0)          &
        (col("city").isNotNull())               &
        (col("timestamp").isNotNull())
    )

    clean_count  = df_clean.count()
    dropped      = raw_count - clean_count
    print(f"  Rows after quality check : {clean_count}")
    print(f"  Rows dropped (bad data)  : {dropped}")

    # ── Add calculated columns ──────────────────────────────────
    df_transformed = df_clean \
        .withColumn(
            "timestamp",
            to_timestamp(col("timestamp"))
        ) \
        .withColumn(
            "date",
            to_date(col("timestamp"))           # e.g. 2025-04-10
        ) \
        .withColumn(
            "hour_of_day",
            hour(col("timestamp"))              # 0 to 23
        ) \
        .withColumn(
            "temperature_f",
            spark_round((col("temperature_c") * 9 / 5) + 32, 2)
        ) \
        .withColumn(
            # Heat index = feels-like temperature combining heat + humidity
            "heat_index_c",
            spark_round(
                -8.78469475556
                + (1.61139411   * col("temperature_c"))
                + (2.33854883889 * col("humidity_pct") / 100)
                - (0.14611605   * col("temperature_c") * col("humidity_pct") / 100),
                2
            )
        ) \
        .withColumn(
            "weather_category",
            when(col("precipitation_mm") > 10, "Heavy Rain")
            .when(col("precipitation_mm") > 0,  "Light Rain")
            .when(col("temperature_c")   > 40,  "Extreme Heat")
            .when(col("temperature_c")   > 35,  "Very Hot")
            .when(col("temperature_c")   < 5,   "Extreme Cold")
            .otherwise("Normal")
        ) \
        .withColumn(
            "processed_at",
            current_timestamp()
        )

    print(f"\n  New columns added:")
    print(f"    date, hour_of_day, temperature_f,")
    print(f"    heat_index_c, weather_category, processed_at")
    print(f"\n  Sample rows:")
    df_transformed.select(
        "city", "date", "hour_of_day",
        "temperature_c", "temperature_f",
        "humidity_pct", "weather_category"
    ).show(5, truncate=False)

    print("="*55)
    return df_transformed

if __name__ == "__main__":
    files = sorted(glob.glob(os.path.join("raw_data", "*.json")))
    if not files:
        print("No raw files found. Run 1_ingest.py first.")
    else:
        latest = files[-1]
        print(f"Processing file: {latest}")
        df = transform(latest)