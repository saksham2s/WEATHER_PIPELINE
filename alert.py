import os
import json
import smtplib
import glob
from datetime import datetime
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart

# ── Hadoop fix for Windows ──────────────────────────────────────
os.environ["HADOOP_HOME"] = "C:\\hadoop"
os.environ["PATH"] += ";C:\\hadoop\\bin"

from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = SparkSession.builder \
    .appName("WeatherAlert") \
    .master("local[*]") \
    .config("spark.sql.shuffle.partitions", "4") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

# ── Load configs ────────────────────────────────────────────────
with open("cities_config.json", "r") as f:
    THRESHOLDS = json.load(f)["alert_thresholds"]

try:
    from config import (
        EMAIL_SENDER, EMAIL_PASSWORD,
        EMAIL_RECEIVER, SMTP_SERVER, SMTP_PORT
    )
    EMAIL_ENABLED = True
except ImportError:
    EMAIL_ENABLED = False
    print("  config.py not found — email alerts disabled.")
    print("  Copy config_template.py to config.py to enable.")

TODAY      = datetime.now().strftime("%Y-%m-%d")
OUTPUT_DIR = "processed_data/weather_gold"

# ── Check thresholds ────────────────────────────────────────────
def check_alerts():
    print("\n" + "="*55)
    print("STEP 5 — ALERTING")
    print("="*55)

    if not os.path.exists(OUTPUT_DIR):
        print("  No processed data found. Run 3_load.py first.")
        return []

    df = spark.read.parquet(OUTPUT_DIR)

    # IMPORTANT — only check today's rows, never old data
    df_today = df.filter(col("date") == TODAY)
    today_count = df_today.count()
    print(f"  Checking {today_count} rows for {TODAY}")
    print(f"  Thresholds: temp>{THRESHOLDS['max_temp_c']}°C | "
          f"rain>{THRESHOLDS['max_rain_mm']}mm | "
          f"wind>{THRESHOLDS['max_wind_kmh']}km/h")

    alerts = []

    # Check 1 — Extreme heat
    hot_rows = df_today.filter(
        col("temperature_c") >= THRESHOLDS["max_temp_c"]
    ).collect()
    for row in hot_rows:
        alerts.append({
            "type":    "EXTREME HEAT",
            "city":    row["city"],
            "value":   f"{row['temperature_c']}°C",
            "time":    str(row["timestamp"]),
            "message": f"Temperature reached {row['temperature_c']}°C"
                       f" (threshold: {THRESHOLDS['max_temp_c']}°C)"
        })

    # Check 2 — Extreme cold
    cold_rows = df_today.filter(
        col("temperature_c") <= THRESHOLDS["min_temp_c"]
    ).collect()
    for row in cold_rows:
        alerts.append({
            "type":    "EXTREME COLD",
            "city":    row["city"],
            "value":   f"{row['temperature_c']}°C",
            "time":    str(row["timestamp"]),
            "message": f"Temperature dropped to {row['temperature_c']}°C"
                       f" (threshold: {THRESHOLDS['min_temp_c']}°C)"
        })

    # Check 3 — Heavy rain
    rain_rows = df_today.filter(
        col("precipitation_mm") >= THRESHOLDS["max_rain_mm"]
    ).collect()
    for row in rain_rows:
        alerts.append({
            "type":    "HEAVY RAIN",
            "city":    row["city"],
            "value":   f"{row['precipitation_mm']}mm",
            "time":    str(row["timestamp"]),
            "message": f"Precipitation {row['precipitation_mm']}mm/hr"
                       f" (threshold: {THRESHOLDS['max_rain_mm']}mm)"
        })

    # Check 4 — High wind
    wind_rows = df_today.filter(
        col("wind_speed_kmh") >= THRESHOLDS["max_wind_kmh"]
    ).collect()
    for row in wind_rows:
        alerts.append({
            "type":    "HIGH WIND",
            "city":    row["city"],
            "value":   f"{row['wind_speed_kmh']} km/h",
            "time":    str(row["timestamp"]),
            "message": f"Wind speed {row['wind_speed_kmh']} km/h"
                       f" (threshold: {THRESHOLDS['max_wind_kmh']} km/h)"
        })

    return alerts

# ── Build and send email ────────────────────────────────────────
def send_alert(alerts):
    if not alerts:
        print("\n  No thresholds crossed today.")
        print("  No email sent.")
        print("="*55)
        return

    print(f"\n  {len(alerts)} alert(s) triggered:")
    for a in alerts:
        print(f"    [{a['type']}] {a['city']} — {a['value']} at {a['time']}")

    # Build email body
    body = f"""
Weather Pipeline Alert Report
==============================
Date     : {TODAY}
Run time : {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}
Alerts   : {len(alerts)} triggered

ALERT DETAILS
==============================
"""
    for i, a in enumerate(alerts, 1):
        body += f"""
{i}. {a['type']}
   City    : {a['city']}
   Value   : {a['value']}
   Time    : {a['time']}
   Detail  : {a['message']}
"""

    body += """
==============================
This is an automated alert from your Weather Pipeline.
"""

    if not EMAIL_ENABLED:
        print("\n  Email content (not sent — config.py missing):")
        print(body)
        print("="*55)
        return

    try:
        msg = MIMEMultipart()
        msg["Subject"] = (
            f"Weather Alert — {len(alerts)} event(s) | {TODAY}"
        )
        msg["From"]    = EMAIL_SENDER
        msg["To"]      = EMAIL_RECEIVER
        msg.attach(MIMEText(body, "plain"))

        with smtplib.SMTP(SMTP_SERVER, SMTP_PORT) as server:
            server.starttls()
            server.login(EMAIL_SENDER, EMAIL_PASSWORD)
            server.send_message(msg)

        print(f"\n  Email sent to: {EMAIL_RECEIVER}")
    except Exception as e:
        print(f"\n  Email failed: {e}")

    print("="*55)

if __name__ == "__main__":
    alerts = check_alerts()
    send_alert(alerts)