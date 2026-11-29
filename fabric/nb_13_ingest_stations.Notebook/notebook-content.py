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

# # nb_13_ingest_stations — daily GBFS station_information snapshot → bronze
# 
# Takes one snapshot per day of every station (name, location, capacity, …) into
# `station_information_raw` (partition `snapshot_date`, replaced if run again the same day).
# These snapshots are what the SCD Type 2 `dim_station` is built from in Phase 3 —
# **start running this daily early**, history cannot be reconstructed later.
# 
# The feed URL is resolved from the GBFS auto-discovery file (`gbfs.json`) so it keeps working
# if the operator moves the feed.
# 
# Note: trip files' `start_station_id` / `end_station_id` match GBFS **`short_name`**.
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

SOURCE = "station_information"
TARGET = tbl("station_information_raw")

cfg = get_config(SOURCE)
opts = get_options(cfg)

STATION_COLS = ["station_id", "short_name", "name", "lat", "lon", "capacity", "region_id",
                "station_type", "has_kiosk", "external_id"]
SCHEMA = T.StructType([T.StructField(c, T.StringType()) for c in STATION_COLS + ["raw_json"]])

def resolve_feed(discovery_url, feed_name, language):
    feeds = get_json(discovery_url)["data"]
    lang = feeds.get(language) or next(iter(feeds.values()))
    for f in lang["feeds"]:
        if f["name"] == feed_name:
            return f["url"]
    raise ValueError(f"feed '{feed_name}' not in {discovery_url}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

with audited(pipeline_run_id, "nb_13_ingest_stations", SOURCE) as stats:
    feed_url = resolve_feed(cfg.url_template, opts["feed_name"], opts.get("language", "en"))
    data = get_json(feed_url)
    stations = data["data"]["stations"]
    feed_ts = dt.datetime.fromtimestamp(data["last_updated"], dt.timezone.utc)
    snapshot_date = dt.date.today().isoformat()

    write_text(f"raw/gbfs/station_information/{snapshot_date}.json", json.dumps(data))

    rows = [tuple(None if s.get(c) is None else str(s.get(c)) for c in STATION_COLS) + (json.dumps(s),)
            for s in stations]
    df = (spark.createDataFrame(rows, SCHEMA)
               .withColumn("feed_last_updated", F.lit(feed_ts.replace(tzinfo=None)))
               .withColumn("feed_url", F.lit(feed_url))
               .withColumn("_ingested_at", F.current_timestamp())
               .withColumn("_pipeline_run_id", F.lit(pipeline_run_id))
               .withColumn("snapshot_date", F.lit(snapshot_date)))
    write_partition(df, TARGET, "snapshot_date", snapshot_date)

    set_watermark(SOURCE, snapshot_date)
    stats["rows_in"] = stats["rows_out"] = len(rows)
    stats["message"] = f"snapshot={snapshot_date}, stations={len(rows)}"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
