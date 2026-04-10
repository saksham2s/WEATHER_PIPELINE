import os
import requests
import json
from datetime import datetime

# ── Hadoop fix for Windows ──────────────────────────────────────
os.environ["HADOOP_HOME"] = "C:\\hadoop"
os.environ["PATH"] += ";C:\\hadoop\\bin"

# ── Load city config ────────────────────────────────────────────
CONFIG_PATH = os.path.join(os.path.dirname(__file__), "cities_config.json")
with open(CONFIG_PATH, "r") as f:
    CONFIG = json.load(f)

CITIES = CONFIG["cities"]

# ── API call for one city ───────────────────────────────────────
def fetch_weather(city_dict):
    name = city_dict["name"]
    lat  = city_dict["lat"]
    lon  = city_dict["lon"]

    url = (
        f"https://api.open-meteo.com/v1/forecast"
        f"?latitude={lat}&longitude={lon}"
        f"&hourly=temperature_2m,relative_humidity_2m,"
        f"windspeed_10m,precipitation"
        f"&forecast_days=1"
        f"&timezone=auto"
    )

    response = requests.get(url, timeout=30)
    response.raise_for_status()
    data = response.json()

    records = []
    hourly = data["hourly"]

    for i in range(len(hourly["time"])):
        records.append({
            "city":             name,
            "latitude":         lat,
            "longitude":        lon,
            "timestamp":        hourly["time"][i],
            "temperature_c":    hourly["temperature_2m"][i],
            "humidity_pct":     hourly["relative_humidity_2m"][i],
            "wind_speed_kmh":   hourly["windspeed_10m"][i],
            "precipitation_mm": hourly["precipitation"][i],
            "ingested_at":      datetime.utcnow().isoformat()
        })
    return records

# ── Ingest all cities ───────────────────────────────────────────
def ingest_all():
    os.makedirs("raw_data", exist_ok=True)
    all_records  = []
    failed_cities = []

    print("\n" + "="*55)
    print("STEP 1 — INGESTION")
    print("="*55)

    for city in CITIES:
        try:
            print(f"  Fetching: {city['name']} ...", end=" ")
            records = fetch_weather(city)
            all_records.extend(records)
            print(f"OK — {len(records)} rows")
        except Exception as e:
            # One city failing should never stop other cities
            print(f"FAILED — {e}")
            failed_cities.append(city["name"])

    if not all_records:
        raise RuntimeError("All city fetches failed. Check internet connection.")

    # File named by date and hour so each run creates a unique file
    filename = f"weather_{datetime.now().strftime('%Y%m%d_%H%M')}.json"
    output_path = os.path.join("raw_data", filename)

    with open(output_path, "w") as f:
        json.dump(all_records, f, indent=2)

    print(f"\n  Total rows ingested : {len(all_records)}")
    print(f"  Cities failed       : {failed_cities if failed_cities else 'None'}")
    print(f"  Saved to            : {output_path}")
    print("="*55)
    return output_path

if __name__ == "__main__":
    ingest_all()