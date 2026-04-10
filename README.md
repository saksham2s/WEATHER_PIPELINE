# Weather Data Pipeline 🌤️

An end-to-end ETL pipeline that ingests real-time weather data 
from a public API, transforms it using PySpark, stores it in 
Parquet format, and triggers email alerts for extreme conditions.

## Architecture
Open-Meteo API → Python Ingest → PySpark Transform → 
Parquet Storage → SQL Analytics → Email Alerts
Orchestrated by: Talend Open Studio

## Tech Stack
- Python 3.10
- Apache PySpark 3.x
- Talend Open Studio (ETL orchestration)
- Open-Meteo API (free, no key required)
- Apache Parquet (columnar storage)
- Windows Task Scheduler (scheduling)

## Pipeline Layers (Medallion Architecture)
| Layer  | Format  | Description                        |
|--------|---------|-------------------------------------|
| Bronze | JSON    | Raw API response, no changes       |
| Silver | Parquet | Cleaned, enriched, partitioned     |
| Gold   | SQL     | Aggregated for analytics           |

## How to Run
1. Clone this repo
2. pip install pyspark requests
3. Copy config_template.py to config.py and fill your email
4. python 1_ingest.py
5. python 2_transform.py
6. python 3_load.py
7. python 4_analyze.py
8. python 5_alert.py

## Features
- Fetches hourly data for 4 Indian cities
- Adds calculated fields: temperature in Fahrenheit, heat index,
  weather category
- Partitioned storage by city for query performance
- Email alerts for: temp > 40°C, rain > 10mm, wind > 60km/h
- Full orchestration and error handling in Talend

## Project Structure
weather_pipeline/
├── 1_ingest.py
├── 2_transform.py
├── 3_load.py
├── 4_analyze.py
├── 5_alert.py
├── config_template.py   ← copy this, fill your email
├── .gitignore
└── README.md