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
# META     },
# META     "warehouse": {
# META       "known_warehouses": []
# META     }
# META   }
# META }

# MARKDOWN ********************

# # nb_11_ingest_weather — Open-Meteo hourly weather → bronze
# 
# Loads the date range after the watermark, up to `today - archive_lag_days`
# (the archive API trails real time by a few days), in chunks of `max_days_per_run`.
# The raw JSON response is kept in `Files/raw/weather/` for lineage/replay; the flattened hourly
# rows are appended to `weather_hourly_raw` (partition `_batch_id`, replaced on re-run).
# Overlaps are de-duplicated in silver.
# 
# Default lakehouse: `lh_bronze`.

# PARAMETERS CELL ********************

pipeline_run_id = "manual"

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

import pandas as pd

SOURCE = "weather_hourly"
TARGET = tbl("weather_hourly_raw")

cfg = get_config(SOURCE)
opts = get_options(cfg)

start = dt.date.fromisoformat(cfg.watermark) + dt.timedelta(days=1)
latest_available = dt.date.today() - dt.timedelta(days=int(opts.get("archive_lag_days", 6)))
end = min(latest_available, start + dt.timedelta(days=int(opts.get("max_days_per_run", 400)) - 1))
print(f"watermark={cfg.watermark} → requesting {start} .. {end}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

with audited(pipeline_run_id, "nb_11_ingest_weather", SOURCE) as stats:
    if start > end:
        stats["message"] = "up to date"
    else:
        params = {
            "latitude": opts["latitude"], "longitude": opts["longitude"],
            "timezone": opts["timezone"], "hourly": opts["hourly"],
            "start_date": start.isoformat(), "end_date": end.isoformat(),
        }
        data = get_json(cfg.url_template, params=params)
        if "hourly" not in data:
            raise RuntimeError(f"unexpected response: {str(data)[:500]}")

        batch_id = f"{start}_{end}"
        write_text(f"raw/weather/{batch_id}.json", json.dumps(data))

        pdf = pd.DataFrame(data["hourly"])                  # one column per variable + 'time'
        pdf = pdf.astype({c: "float64" for c in pdf.columns if c != "time"})
        pdf["latitude"] = float(data["latitude"])           # grid cell actually used
        pdf["longitude"] = float(data["longitude"])
        pdf["timezone"] = data["timezone"]
        units = data.get("hourly_units", {})

        df = (spark.createDataFrame(pdf)
                   .withColumn("units", F.lit(json.dumps(units)))
                   .withColumn("_ingested_at", F.current_timestamp())
                   .withColumn("_pipeline_run_id", F.lit(pipeline_run_id))
                   .withColumn("_batch_id", F.lit(batch_id)))
        write_partition(df, TARGET, "_batch_id", batch_id)

        set_watermark(SOURCE, end.isoformat())
        stats["rows_in"] = stats["rows_out"] = len(pdf)
        stats["message"] = f"range={batch_id}"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
