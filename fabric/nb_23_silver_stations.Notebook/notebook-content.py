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
# META     "environment": {
# META       "environmentId": "3d284130-fd34-b017-40da-b3e938b2efd0",
# META       "workspaceId": "00000000-0000-0000-0000-000000000000"
# META     }
# META   }
# META }

# MARKDOWN ********************

# # nb_23_silver_stations — bronze GBFS snapshots → `lh_silver.station_snapshot`
# 
# Types each daily snapshot (`lat`/`lon` → double, `capacity` → int, `has_kiosk` → boolean,
# `snapshot_date` → date): one row per station per `snapshot_date`.
# 
# Processes snapshot dates newer than the latest one in silver, plus the latest one again
# (bronze replaces a day's snapshot if nb_13 runs twice that day). Each date's partition is
# replaced, so re-runs never duplicate. Phase 3 builds the SCD2 `dim_station` from this table.
# 
# Reminder: trips' `start_station_id` matches **`short_name`** here, not `station_id`.
# 
# Default lakehouse: `lh_bronze`.

# PARAMETERS CELL ********************

pipeline_run_id = "manual"
full_reload = False   # True = reprocess every snapshot in bronze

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

from pyspark.sql import Window

SOURCE = "station_information"
BRONZE = tbl("station_information_raw")
SILVER = tbl("station_snapshot", lakehouse="lh_silver")

bronze_dates = sorted(r[0] for r in spark.table(BRONZE).select("snapshot_date").distinct().collect())
latest_done = None
if spark.catalog.tableExists(SILVER) and not full_reload:
    d = spark.table(SILVER).agg(F.max("snapshot_date")).first()[0]
    latest_done = d.isoformat() if d else None
todo = [d for d in bronze_dates if latest_done is None or d >= latest_done]
print(f"bronze snapshots: {len(bronze_dates)}, latest in silver: {latest_done}, to process: {todo}")

def to_silver(df):
    w = Window.partitionBy("station_id").orderBy(F.desc("_ingested_at"))
    return (df.select(
                "station_id", "short_name", "name",
                F.col("lat").cast("double").alias("lat"),
                F.col("lon").cast("double").alias("lon"),
                F.col("capacity").cast("int").alias("capacity"),
                "region_id", "station_type",
                (F.lower("has_kiosk") == "true").alias("has_kiosk"),
                "external_id", "feed_last_updated", "_ingested_at",
                F.to_date("snapshot_date").alias("snapshot_date"))
              .filter(F.col("station_id").isNotNull())
              .withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

with audited(pipeline_run_id, "nb_23_silver_stations", SOURCE) as stats:
    for d in todo:
        src = spark.table(BRONZE).filter(F.col("snapshot_date") == d)
        write_partition(to_silver(src), SILVER, "snapshot_date", d)
        n_in = src.count()
        n_out = spark.table(SILVER).filter(F.col("snapshot_date") == d).count()
        print(f"{d}: bronze={n_in:,} silver={n_out:,}")
        stats["rows_in"] += n_in
        stats["rows_out"] += n_out
    stats["message"] = f"snapshots={todo}" if todo else "up to date"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(spark.table(SILVER).groupBy("snapshot_date").count().orderBy(F.desc("snapshot_date")))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
