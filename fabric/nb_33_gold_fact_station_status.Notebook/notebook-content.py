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

# # nb_33_gold_fact_station_status — real-time station status → `lh_gold.fact_station_status_hourly`
# 
# Source: the Eventhouse table `StationStatus`, made available in OneLake and shortcut into
# `lh_gold` (step 4.5). One row per station report (bikes / docks available, `last_reported`,
# `feed_last_updated` in Unix seconds).
# 
# Output grain: **station × hour** (UTC hour, with NYC-local `date_key` / `time_key`):
# 
# | Column | Meaning |
# |---|---|
# | `avg_bikes`, `min_bikes`, `avg_docks` | availability in the hour |
# | `samples`, `samples_empty`, `samples_full` | reports in the hour; with 0 bikes; with 0 docks |
# | `observed_min` | minutes of that hour in which the poller was running |
# | `minutes_empty`, `minutes_full` | `samples_empty / samples * observed_min` (same for full) |
# | `station_sk` | point-in-time lookup in `dim_station` on `station_id`; `-1` if unknown |
# 
# Reports from stations that are not in service (`is_installed = 0` or `is_renting = 0`) are
# ignored: such stations show 0 bikes without being empty because of demand.
# 
# Only polled minutes count: hours (or parts of hours) without the poller add nothing, and a
# stale report (a station that last reported hours ago) cannot fill an hour on its own.
# 
# Incremental: recomputes from 2 hours before the newest hour in the fact (late-arriving data)
# and replaces that range. `full_reload = True` rebuilds everything.
# 
# Default lakehouse: `lh_bronze`.


# PARAMETERS CELL ********************

pipeline_run_id = "manual"
full_reload = False
source_table = "StationStatus"    # name of the OneLake shortcut in lh_gold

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

SRC = tbl(source_table, lakehouse="lh_gold")
DIM_STATION = tbl("dim_station", lakehouse="lh_gold")
FACT = tbl("fact_station_status_hourly", lakehouse="lh_gold")
UNKNOWN_SK = -1
LOCAL_TZ = "America/New_York"
LATE_DATA_HOURS = 2

spark.conf.set("spark.sql.session.timeZone", "UTC")   # hour buckets are UTC; local keys derived below

since = None   # 'yyyy-MM-dd HH:mm:ss' in UTC, kept as a string so Python's local time zone never applies
if spark.catalog.tableExists(FACT) and not full_reload:
    since = (spark.table(FACT)
             .agg(F.date_format(F.max("hour_utc") - F.expr(f"INTERVAL {LATE_DATA_HOURS} HOURS"),
                                "yyyy-MM-dd HH:mm:ss"))
             .first()[0])
print(f"recomputing hours from: {since or 'the beginning'}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def build(since):
    raw = (spark.table(SRC)
           .select("station_id",
                   F.col("num_bikes_available").cast("int").alias("bikes"),
                   F.col("num_docks_available").cast("int").alias("docks"),
                   ((F.col("is_installed") == 1) & (F.col("is_renting") == 1)).alias("in_service"),
                   F.col("last_reported").cast("long").alias("last_reported"),
                   F.timestamp_seconds(F.col("last_reported").cast("long")).alias("ts"),
                   F.timestamp_seconds(F.col("feed_last_updated").cast("long")).alias("polled"))
           .filter(F.col("last_reported") > 86400)              # placeholder dates of retired stations
           .dropDuplicates(["station_id", "last_reported"]))   # a poller restart resends unchanged reports
    if since is not None:
        start = F.lit(since).cast("timestamp")
        raw = raw.filter((F.col("ts") >= start) | (F.col("polled") >= start))

    # minutes of each hour in which the poller was running (one poll per ~minute)
    coverage = (raw.groupBy(F.date_trunc("hour", "polled").alias("hour_utc"))
                   .agg(F.countDistinct(F.date_trunc("minute", "polled")).alias("observed_min")))

    # out-of-service stations (not installed / not renting) report 0 bikes all day: they are not
    # "empty because of demand", so they are left out of the availability metrics
    per_hour = (raw.filter("in_service")
                   .groupBy("station_id", F.date_trunc("hour", "ts").alias("hour_utc"))
                   .agg(F.avg("bikes").alias("avg_bikes"),
                        F.min("bikes").alias("min_bikes"),
                        F.avg("docks").alias("avg_docks"),
                        F.count("*").alias("samples"),
                        F.sum((F.col("bikes") == 0).cast("int")).alias("samples_empty"),
                        F.sum((F.col("docks") == 0).cast("int")).alias("samples_full")))

    hourly = (per_hour.join(coverage, "hour_utc", "inner")          # drops hours nobody polled
              .withColumn("minutes_empty", F.round(F.col("samples_empty") / F.col("samples") * F.col("observed_min"), 1))
              .withColumn("minutes_full", F.round(F.col("samples_full") / F.col("samples") * F.col("observed_min"), 1))
              .withColumn("hour_local", F.from_utc_timestamp("hour_utc", LOCAL_TZ))
              .withColumn("local_date", F.to_date("hour_local")))
    if since is not None:
        hourly = hourly.filter(F.col("hour_utc") >= F.lit(since).cast("timestamp"))

    # point-in-time station key (dim_station validity is in NYC dates)
    stations = F.broadcast(spark.table(DIM_STATION).filter(F.col("station_sk") != UNKNOWN_SK)
                           .select(F.col("station_id").alias("_sid"), "station_sk", "valid_from", "valid_to"))
    hourly = (hourly.join(stations, (F.col("station_id") == F.col("_sid"))
                          & (F.col("local_date") >= F.col("valid_from"))
                          & (F.col("local_date") < F.col("valid_to")), "left")
              .withColumn("station_sk", F.coalesce("station_sk", F.lit(UNKNOWN_SK))))

    return hourly.select(
        F.date_format("hour_local", "yyyyMMdd").cast("int").alias("date_key"),
        F.hour("hour_local").alias("time_key"),
        "station_sk", "station_id", "hour_utc",
        F.round("avg_bikes", 2).alias("avg_bikes"), "min_bikes", F.round("avg_docks", 2).alias("avg_docks"),
        "samples", "samples_empty", "samples_full", "observed_min", "minutes_empty", "minutes_full")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

with audited(pipeline_run_id, "nb_33_gold_fact_station_status", "fact_station_status_hourly") as stats:
    fact = build(since)
    writer = fact.write.format("delta").option("mergeSchema", "true")
    if since is None:
        writer.mode("overwrite").option("overwriteSchema", "true").saveAsTable(FACT)
    else:
        writer.mode("overwrite").option("replaceWhere", f"hour_utc >= '{since}'").saveAsTable(FACT)

    out = spark.table(FACT)
    changed = out if since is None else out.filter(F.col("hour_utc") >= F.lit(since).cast("timestamp"))
    stats["rows_out"] = changed.count()
    unknown = changed.filter(f"station_sk = {UNKNOWN_SK}").count()
    stats["message"] = (f"since={since}, rows={stats['rows_out']}, unknown_station={unknown}, "
                        f"total_rows={out.count()}")
    dupes = out.groupBy("station_id", "hour_utc").count().filter("count > 1").count()
    if dupes:
        raise RuntimeError(f"{dupes} duplicate station × hour rows in {FACT}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(spark.table(FACT).groupBy("hour_utc", "date_key", "time_key")
        .agg(F.count("*").alias("stations"), F.max("observed_min").alias("observed_min"),
             F.round(F.sum("minutes_empty"), 0).alias("station_minutes_empty"))
        .orderBy(F.desc("hour_utc")))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
