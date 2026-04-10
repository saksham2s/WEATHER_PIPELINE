import os
import glob
from datetime import datetime, timedelta

os.environ["HADOOP_HOME"] = "C:\\hadoop"
os.environ["PATH"] = "C:\\hadoop\\bin;" + os.environ.get("PATH", "")

from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("WeatherAnalysis") \
    .master("local[*]") \
    .config("spark.sql.shuffle.partitions", "4") \
    .config("spark.hadoop.mapreduce.fileoutputcommitter.marksuccessfuljobs", "false") \
    .config("spark.hadoop.fs.file.impl", "org.apache.hadoop.fs.LocalFileSystem") \
    .config("spark.hadoop.fs.file.impl.disable.cache", "true") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

OUTPUT_DIR  = "processed_data/weather_gold"
REPORTS_DIR = "reports"

TODAY     = datetime.now().strftime("%Y-%m-%d")
YESTERDAY = (datetime.now() - timedelta(days=1)).strftime("%Y-%m-%d")
LAST_7    = (datetime.now() - timedelta(days=7)).strftime("%Y-%m-%d")

# ── Date filter helper ───────────────────────────────────────────
def get_date_filter(mode):
    if mode == "today":
        return f"WHERE date = '{TODAY}'", f"Today ({TODAY})"
    elif mode == "yesterday":
        return f"WHERE date = '{YESTERDAY}'", f"Yesterday ({YESTERDAY})"
    elif mode == "last_7_days":
        return f"WHERE date >= '{LAST_7}'", "Last 7 Days"
    elif mode == "all_time":
        return "", "All Time"
    else:
        return f"WHERE date = '{mode}'", f"Date: {mode}"

# ── Save all reports to Excel ────────────────────────────────────
# FIX: removed the broken column auto-width logic that caused max() error
def save_excel(report_dict, label):
    try:
        import pandas as pd
        from openpyxl.styles import PatternFill, Font, Alignment, Border, Side
        from openpyxl.utils import get_column_letter

        os.makedirs(REPORTS_DIR, exist_ok=True)
        timestamp  = datetime.now().strftime("%Y%m%d_%H%M")
        excel_path = os.path.join(REPORTS_DIR, f"weather_report_{timestamp}.xlsx")

        with pd.ExcelWriter(excel_path, engine="openpyxl") as writer:
            for sheet_name, spark_df in report_dict.items():

                # Convert Spark DataFrame to Pandas
                try:
                    pandas_df = spark_df.toPandas()
                except Exception as e:
                    print(f"  Could not convert {sheet_name}: {e}")
                    continue

                if pandas_df.empty:
                    # Still write the sheet but with a note
                    pandas_df = pd.DataFrame(
                        [["No data for this period"]],
                        columns=["Note"]
                    )

                # Write to sheet — sheet name max 31 chars for Excel
                safe_name = sheet_name[:31]
                pandas_df.to_excel(
                    writer,
                    sheet_name=safe_name,
                    index=False,
                    startrow=1       # leave row 1 for the title
                )

                ws = writer.sheets[safe_name]

                # ── Write sheet title in row 1 ───────────────────
                ws.cell(row=1, column=1).value = sheet_name
                ws.cell(row=1, column=1).font = Font(
                    bold=True, size=12, color="FFFFFF"
                )
                ws.cell(row=1, column=1).fill = PatternFill(
                    fill_type="solid", fgColor="2E4057"
                )
                ws.cell(row=1, column=1).alignment = Alignment(
                    horizontal="left", vertical="center"
                )
                # Merge title across all columns
                if len(pandas_df.columns) > 1:
                    ws.merge_cells(
                        start_row=1, start_column=1,
                        end_row=1,   end_column=len(pandas_df.columns)
                    )

                # ── Style the header row (row 2) ─────────────────
                header_fill = PatternFill(
                    fill_type="solid", fgColor="4A90D9"
                )
                header_font = Font(bold=True, color="FFFFFF", size=10)
                for col_idx in range(1, len(pandas_df.columns) + 1):
                    cell = ws.cell(row=2, column=col_idx)
                    cell.fill   = header_fill
                    cell.font   = header_font
                    cell.alignment = Alignment(
                        horizontal="center", vertical="center"
                    )

                # ── Alternate row colours for data rows ──────────
                light_fill = PatternFill(
                    fill_type="solid", fgColor="F0F4FA"
                )
                for row_idx in range(3, len(pandas_df) + 3):
                    for col_idx in range(1, len(pandas_df.columns) + 1):
                        cell = ws.cell(row=row_idx, column=col_idx)
                        if row_idx % 2 == 0:
                            cell.fill = light_fill
                        cell.alignment = Alignment(
                            horizontal="center", vertical="center"
                        )

                # ── Auto-width columns (FIXED — no max() conflict) ─
                for col_idx, column_name in enumerate(
                    pandas_df.columns, start=1
                ):
                    col_letter = get_column_letter(col_idx)

                    # Get the max length of data in this column safely
                    values = pandas_df[column_name].astype(str).tolist()
                    values.append(str(column_name))   # include header
                    lengths = [len(str(v)) for v in values]
                    best_width = sorted(lengths)[-1] + 4  # largest + padding

                    # Cap between 10 and 40
                    ws.column_dimensions[col_letter].width = min(
                        max(best_width, 10), 40
                    )

                # ── Add thin borders to all cells ────────────────
                thin = Border(
                    left   = Side(style="thin", color="CCCCCC"),
                    right  = Side(style="thin", color="CCCCCC"),
                    top    = Side(style="thin", color="CCCCCC"),
                    bottom = Side(style="thin", color="CCCCCC")
                )
                for row in ws.iter_rows(
                    min_row=2,
                    max_row=len(pandas_df) + 2,
                    min_col=1,
                    max_col=len(pandas_df.columns)
                ):
                    for cell in row:
                        cell.border = thin

        print(f"\n  Excel saved → {excel_path}")
        print(f"  Sheets written: {list(report_dict.keys())}")
        return excel_path

    except ImportError:
        print("\n  pip install pandas openpyxl   ← run this first")
    except Exception as e:
        print(f"\n  Excel save failed: {e}")
        import traceback
        traceback.print_exc()

# ── Main analytics function ──────────────────────────────────────
def analyze(mode="today"):
    print("\n" + "="*55)
    print("STEP 4 — ANALYTICS")
    print("="*55)

    if not os.path.exists(OUTPUT_DIR):
        print("  No Gold layer data. Run 3_load.py first.")
        return

    df = spark.read.parquet(OUTPUT_DIR)
    df.createOrReplaceTempView("weather")

    date_filter, label = get_date_filter(mode)

    # AND version for WHERE + AND chaining
    and_filter = date_filter.replace("WHERE", "AND") \
        if date_filter else ""

    total_rows  = df.count()
    period_rows = spark.sql(
        f"SELECT COUNT(*) AS c FROM weather {date_filter}"
    ).collect()[0]["c"]

    print(f"  Period           : {label}")
    print(f"  Total DB rows    : {total_rows}")
    print(f"  Rows this period : {period_rows}")

    os.makedirs(REPORTS_DIR, exist_ok=True)
    all_reports = {}   # will hold all DataFrames → Excel sheets

    # ── Report 1: City Summary ───────────────────────────────────
    print(f"\n{'─'*55}")
    print(f"  REPORT 1 — City Summary ({label})")
    print(f"{'─'*55}")
    r1 = spark.sql(f"""
        SELECT
            city,
            ROUND(AVG(temperature_c), 1)      AS avg_temp_c,
            MAX(temperature_c)                AS max_temp_c,
            MIN(temperature_c)                AS min_temp_c,
            ROUND(AVG(temperature_f), 1)      AS avg_temp_f,
            ROUND(AVG(humidity_pct), 1)       AS avg_humidity_pct,
            ROUND(AVG(wind_speed_kmh), 1)     AS avg_wind_kmh,
            ROUND(SUM(precipitation_mm), 1)   AS total_rain_mm,
            ROUND(AVG(heat_index_c), 1)       AS avg_heat_index,
            COUNT(*)                          AS total_records
        FROM weather
        {date_filter}
        GROUP BY city
        ORDER BY avg_temp_c DESC
    """)
    r1.show(truncate=False)
    all_reports["1 - City Summary"] = r1

    # ── Report 2: Hottest Hours ──────────────────────────────────
    print(f"\n{'─'*55}")
    print(f"  REPORT 2 — Hottest Hours ({label})")
    print(f"{'─'*55}")
    r2 = spark.sql(f"""
        SELECT
            hour_of_day,
            ROUND(AVG(temperature_c), 1)  AS avg_temp_c,
            MAX(temperature_c)            AS max_temp_c,
            ROUND(AVG(humidity_pct), 1)   AS avg_humidity,
            COUNT(*)                      AS readings
        FROM weather
        {date_filter}
        GROUP BY hour_of_day
        ORDER BY avg_temp_c DESC
    """)
    r2.show(10, truncate=False)
    all_reports["2 - Hourly Trend"] = r2

    # ── Report 3: Extreme Events ─────────────────────────────────
    print(f"\n{'─'*55}")
    print(f"  REPORT 3 — Extreme Events ({label})")
    print(f"{'─'*55}")
    r3 = spark.sql(f"""
        SELECT
            CAST(date AS STRING)          AS date,
            city,
            CAST(timestamp AS STRING)     AS timestamp,
            temperature_c,
            humidity_pct,
            precipitation_mm,
            wind_speed_kmh,
            heat_index_c,
            weather_category
        FROM weather
        WHERE weather_category != 'Normal'
        {and_filter}
        ORDER BY date DESC, temperature_c DESC
    """)
    count_extreme = r3.count()
    if count_extreme == 0:
        print("  No extreme events in this period.")
    else:
        r3.show(20, truncate=False)
        print(f"  Total extreme events: {count_extreme}")
    all_reports["3 - Extreme Events"] = r3

    # ── Report 4: Morning vs Afternoon ───────────────────────────
    print(f"\n{'─'*55}")
    print(f"  REPORT 4 — Morning vs Afternoon ({label})")
    print(f"{'─'*55}")
    r4 = spark.sql(f"""
        SELECT
            city,
            ROUND(AVG(CASE WHEN hour_of_day < 12
                THEN humidity_pct END), 1)   AS morning_humidity,
            ROUND(AVG(CASE WHEN hour_of_day >= 12
                THEN humidity_pct END), 1)   AS afternoon_humidity,
            ROUND(AVG(CASE WHEN hour_of_day < 12
                THEN temperature_c END), 1)  AS morning_temp_c,
            ROUND(AVG(CASE WHEN hour_of_day >= 12
                THEN temperature_c END), 1)  AS afternoon_temp_c
        FROM weather
        {date_filter}
        GROUP BY city
        ORDER BY city
    """)
    r4.show(truncate=False)
    all_reports["4 - Morning vs Afternoon"] = r4

    # ── Report 5: Category Breakdown ────────────────────────────
    print(f"\n{'─'*55}")
    print(f"  REPORT 5 — Category Breakdown ({label})")
    print(f"{'─'*55}")
    r5 = spark.sql(f"""
        SELECT
            weather_category,
            COUNT(*)                        AS event_count,
            ROUND(AVG(temperature_c), 1)    AS avg_temp_c,
            ROUND(AVG(humidity_pct), 1)     AS avg_humidity,
            ROUND(SUM(precipitation_mm), 1) AS total_rain_mm
        FROM weather
        {date_filter}
        GROUP BY weather_category
        ORDER BY event_count DESC
    """)
    r5.show(truncate=False)
    all_reports["5 - Category Breakdown"] = r5

    # ── Report 6: Day by Day (multi-day modes only) ───────────────
    if mode in ("last_7_days", "all_time"):
        print(f"\n{'─'*55}")
        print(f"  REPORT 6 — Day by Day Trend ({label})")
        print(f"{'─'*55}")
        r6 = spark.sql(f"""
            SELECT
                CAST(date AS STRING)              AS date,
                ROUND(AVG(temperature_c), 1)      AS avg_temp_c,
                MAX(temperature_c)                AS max_temp_c,
                MIN(temperature_c)                AS min_temp_c,
                ROUND(SUM(precipitation_mm), 1)   AS total_rain_mm,
                COUNT(*)                          AS total_records
            FROM weather
            {date_filter}
            GROUP BY date
            ORDER BY date ASC
        """)
        r6.show(truncate=False)
        all_reports["6 - Daily Trend"] = r6

    # ── Save all sheets to one Excel file ───────────────────────
    save_excel(all_reports, label)

    print(f"\n  Done. Period: {label}")
    print("="*55)

if __name__ == "__main__":
    analyze(mode="today")
    # analyze(mode="yesterday")
    # analyze(mode="last_7_days")
    # analyze(mode="all_time")
    # analyze(mode="2025-04-10")