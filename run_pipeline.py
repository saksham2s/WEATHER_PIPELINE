import os
import sys
import glob
from datetime import datetime

os.environ["HADOOP_HOME"] = "C:\\hadoop"
os.environ["PATH"] += ";C:\\hadoop\\bin"

def run_pipeline():
    print("\n" + " "*55)
    print("  WEATHER PIPELINE — FULL RUN")
    print(f"  Started: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print(" "*55)

    try:
        # Step 1 — Ingest
        from ingest import ingest_all
        output_path = ingest_all()

        # Step 2 + 3 — Transform and Load
        from transform import transform
        from load import load
        df = transform(output_path)
        load(df)

        # Step 4 — Analyze (change mode here)
        from analyze import analyze
        analyze(mode="today")

        # Step 5 — Alert
        from alert import check_alerts, send_alert
        alerts = check_alerts()
        send_alert(alerts)

        print("\n" + " "*55)
        print("  PIPELINE COMPLETE — ALL STEPS PASSED")
        print(f"  Finished: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
        print(" "*55)

    except Exception as e:
        print(f"\n  PIPELINE FAILED at step: {e}")
        print("  Check logs above for details.")
        sys.exit(1)

if __name__ == "__main__":
    run_pipeline()