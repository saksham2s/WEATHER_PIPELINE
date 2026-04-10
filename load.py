import os
import glob
from datetime import datetime

# ── Hadoop fix for Windows ──────────────────────────────────────
os.environ["HADOOP_HOME"] = "C:\\hadoop"
os.environ["PATH"] += ";C:\\hadoop\\bin"

from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("WeatherLoad") \
    .master("local[*]") \
    .config("spark.sql.shuffle.partitions", "4") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

OUTPUT_DIR = "processed_data/weather_gold"

def load(df_transformed):
    print("\n" + "="*55)
    print("STEP 3 — LOAD")
    print("="*55)

    os.makedirs(OUTPUT_DIR, exist_ok=True)

    # Partition by date then city
    # Creates folders like: weather_gold/date=2025-04-10/city=Delhi/
    df_transformed.write \
        .mode("append") \
        .partitionBy("date", "city") \
        .parquet(OUTPUT_DIR)

    # Show what was written
    print(f"  Written to: {OUTPUT_DIR}")
    print(f"\n  Partition structure:")
    for date_dir in sorted(glob.glob(f"{OUTPUT_DIR}/date=*")):
        date_label = date_dir.split("=")[-1]
        print(f"\n    date={date_label}/")
        for city_dir in sorted(glob.glob(f"{date_dir}/city=*")):
            city_label = city_dir.split("=")[-1]
            files      = glob.glob(f"{city_dir}/*.parquet")
            size_kb    = sum(
                os.path.getsize(f) for f in files
            ) // 1024
            print(f"      city={city_label}/ "
                  f"— {len(files)} file(s), ~{size_kb} KB")

    total = df_transformed.count()
    print(f"\n  Total rows written: {total}")
    print("="*55)

if __name__ == "__main__":
    # Re-run transform then load
    from transform import transform
    files = sorted(glob.glob(os.path.join("raw_data", "*.json")))
    if not files:
        print("No raw files. Run 1_ingest.py first.")
    else:
        df = transform(files[-1])
        load(df)