HOW TALEND FITS IN THIS PROJECT
================================

In a production setup, Talend Open Studio orchestrates the full pipeline:

JOB 1: tFTPGet / tHTTPRequest → Fetch from Open-Meteo API (tRESTClient)
JOB 2: tMap → Transform fields (add temperature_f, heat_index, weather_category)
JOB 3: tFileOutputParquet → Write to Parquet files
JOB 4: tRunJob (master job) → Run JOB1 → JOB2 → JOB3 in sequence
JOB 5: tSendMail → Send alert email if conditions met

Scheduling: Use Talend Scheduler or tLoop with tSleep(3600) for hourly runs

Key Talend components used:
- tRESTClient: Call the Open-Meteo REST API
- tMap: Column transformations and joining
- tLogRow: Debug logging
- tDie / tWarn: Error handling
- tSendMail: Email alerts
- tFileOutputParquet: Write output files