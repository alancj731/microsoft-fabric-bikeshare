# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "94a15ab6-da94-4fcf-bc00-2571121639d3",
# META       "default_lakehouse_name": "lh_bronze",
# META       "default_lakehouse_workspace_id": "ee78f271-8f3f-487d-87e6-1673ddff62cf",
# META       "known_lakehouses": [
# META         {
# META           "id": "94a15ab6-da94-4fcf-bc00-2571121639d3"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # nb_01_setup_config — create the metadata & audit tables
# 
# Run once (safe to re-run). Creates:
# 
# * `ingestion_config` — one row per source; drives `pl_ingest_master`
# * `etl_run_log` — audit row per notebook run
# 
# Existing config is **kept** unless `reset_config = True` (which resets all watermarks).
# 
# Default lakehouse: `lh_bronze`.

# PARAMETERS CELL ********************

pipeline_run_id = "manual"
reset_config = False

# History start points (the watermark is stored as "last loaded", i.e. one step before these)
trips_start_month = "2026-01"     # Citi Bike monthly files exist from 2024-01; earlier years are yearly bundles
weather_start_date = "2026-01-01"
holidays_start_year = 2026

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

%run nb_00_common

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import Row

def _month_before(yyyy_mm):
    d = dt.date.fromisoformat(yyyy_mm + "-01") - dt.timedelta(days=1)
    return d.strftime("%Y-%m")

CONFIG_SCHEMA = T.StructType([
    T.StructField("source", T.StringType(), False),
    T.StructField("enabled", T.BooleanType()),
    T.StructField("load_type", T.StringType()),
    T.StructField("notebook", T.StringType()),
    T.StructField("url_template", T.StringType()),
    T.StructField("options", T.StringType()),      # JSON with source-specific settings
    T.StructField("watermark", T.StringType()),    # last successfully loaded period
    T.StructField("description", T.StringType()),
    T.StructField("updated_at", T.TimestampType()),
])

NYC = {"latitude": 40.7128, "longitude": -74.0060, "timezone": "America/New_York"}

config_rows = [
    ("citibike_trips", True, "monthly", "nb_10_ingest_trips",
     "https://s3.amazonaws.com/tripdata/{yyyymm}-citibike-tripdata.zip",
     json.dumps({"max_months_per_run": 2}),
     _month_before(trips_start_month),
     "Citi Bike monthly trip history (public HTTPS download, zip of CSV parts)"),
    ("weather_hourly", True, "daily", "nb_11_ingest_weather",
     "https://archive-api.open-meteo.com/v1/archive",
     json.dumps({**NYC, "max_days_per_run": 400, "archive_lag_days": 6,
                 "hourly": "temperature_2m,apparent_temperature,relative_humidity_2m,precipitation,"
                           "rain,snowfall,snow_depth,cloud_cover,wind_speed_10m,wind_gusts_10m,weather_code"}),
     (dt.date.fromisoformat(weather_start_date) - dt.timedelta(days=1)).isoformat(),
     "Open-Meteo hourly historical weather for NYC"),
    ("holidays", True, "yearly", "nb_12_ingest_holidays",
     "https://date.nager.at/api/v3/PublicHolidays/{year}/{country}",
     json.dumps({"country": "US", "years_ahead": 1}),
     str(holidays_start_year - 1),
     "Nager.Date public holidays (US federal + state)"),
    ("station_information", True, "snapshot", "nb_13_ingest_stations",
     "https://gbfs.citibikenyc.com/gbfs/gbfs.json",
     json.dumps({"feed_name": "station_information", "language": "en"}),
     None,
     "Daily snapshot of GBFS station_information (feeds the SCD2 station dimension)"),
]

config_df = (spark.createDataFrame([(*r, _utcnow()) for r in config_rows], CONFIG_SCHEMA))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

cfg_table = tbl("ingestion_config")

if reset_config or not spark.catalog.tableExists(cfg_table):
    config_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(cfg_table)
    print(f"{cfg_table}: (re)created")
else:
    # Add new sources only; keep existing rows (and their watermarks) untouched
    config_df.createOrReplaceTempView("new_config")
    spark.sql(f"""
        MERGE INTO {cfg_table} t
        USING new_config s ON t.source = s.source
        WHEN NOT MATCHED THEN INSERT *
    """)
    print(f"{cfg_table}: existing rows kept, new sources added")

if not spark.catalog.tableExists(tbl("etl_run_log")):
    spark.createDataFrame([], RUN_LOG_SCHEMA).write.format("delta").saveAsTable(tbl("etl_run_log"))
    print(f"{tbl('etl_run_log')}: created")

log_run(pipeline_run_id, "nb_01_setup_config", "setup", "Succeeded", message=f"reset_config={reset_config}")
display(spark.table(cfg_table).orderBy("source"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
