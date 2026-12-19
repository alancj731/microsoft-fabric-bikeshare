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
# META           "id": "bf28e73b-7b29-45d5-86e1-9619aea4cd9e"
# META         },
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

# # nb_32_gold_fact_trip — `lh_silver.trips` → `lh_gold.fact_trip`
# 
# One row per trip, with the keys of the star schema:
# 
# | Column | From |
# |---|---|
# | `start_date_key`, `end_date_key` | `yyyyMMdd` of `started_at` / `ended_at` → `dim_date` |
# | `start_time_key`, `end_time_key` | hour 0–23 → `dim_time` |
# | `start_station_sk`, `end_station_sk` | **point-in-time** lookup in `dim_station` (SCD2): `short_name = station id` and `valid_from <= trip_date < valid_to`; `-1` (unknown) when there is no match |
# | `weather_hour_key` | `yyyyMMddHH` of the start hour → `lh_silver.weather_hourly` |
# 
# Incremental by month: months in silver that are not in the fact yet (or listed in
# `reprocess_months`) are written with `replaceWhere` on the `trip_month` partition, so re-runs never
# duplicate. Use `full_reload = True` after rebuilding `dim_station`.
# 
# Default lakehouse: `lh_bronze`. Run after `nb_20_silver_trips`, `nb_30_gold_dims`, `nb_31_gold_dim_station`.

# PARAMETERS CELL ********************

pipeline_run_id = "manual"
reprocess_months = ""   # e.g. "2026-03,2026-04"
full_reload = False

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

TRIPS = tbl("trips", lakehouse="lh_silver")
DIM_STATION = tbl("dim_station", lakehouse="lh_gold")
FACT = tbl("fact_trip", lakehouse="lh_gold")
UNKNOWN_SK = -1

# V-Order: Fabric's read-optimised Parquet layout (helps Power BI Direct Lake and the SQL endpoint).
# Runtime 1.3 setting; newer runtimes call it spark.sql.parquet.vorder.enabled.
spark.conf.set("spark.sql.parquet.vorder.default", "true")

def months_in(table, col):
    if not spark.catalog.tableExists(table):
        return set()
    return {r[0] for r in spark.table(table).select(col).distinct().collect()}

if full_reload:
    spark.sql(f"DROP TABLE IF EXISTS {FACT}")

silver_months = months_in(TRIPS, "_source_month")
done = months_in(FACT, "trip_month")
redo = {m.strip() for m in reprocess_months.split(",") if m.strip()}
todo = sorted((silver_months - done) | (redo & silver_months))
print(f"silver months: {len(silver_months)}, in fact: {len(done)}, to process: {todo}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# station versions: small (thousands of rows) → broadcast to every executor, no shuffle of trips
stations = F.broadcast(
    spark.table(DIM_STATION).filter(F.col("station_sk") != UNKNOWN_SK)
         .select("station_sk", "short_name", "valid_from", "valid_to"))

def lookup_station(trips, id_col, sk_col):
    """Point-in-time SCD2 lookup: the station version valid on the trip's start date."""
    s = stations.select(F.col("station_sk").alias(sk_col), F.col("short_name").alias("_sn"),
                        F.col("valid_from").alias("_vf"), F.col("valid_to").alias("_vt"))
    cond = ((F.col(id_col) == F.col("_sn"))
            & (F.col("trip_date") >= F.col("_vf"))
            & (F.col("trip_date") < F.col("_vt")))
    return (trips.join(s, cond, "left")
                 .withColumn(sk_col, F.coalesce(F.col(sk_col), F.lit(UNKNOWN_SK)))
                 .drop("_sn", "_vf", "_vt"))

def build_fact(month):
    t = spark.table(TRIPS).filter(F.col("_source_month") == month)
    t = lookup_station(t, "start_station_id", "start_station_sk")
    t = lookup_station(t, "end_station_id", "end_station_sk")
    return t.select(
        "ride_id",
        F.date_format("started_at", "yyyyMMdd").cast("int").alias("start_date_key"),
        F.date_format("ended_at", "yyyyMMdd").cast("int").alias("end_date_key"),
        F.hour("started_at").alias("start_time_key"),
        F.hour("ended_at").alias("end_time_key"),
        "start_station_sk",
        "end_station_sk",
        F.date_format(F.date_trunc("hour", "started_at"), "yyyyMMddHH").cast("int").alias("weather_hour_key"),
        "rideable_type",
        F.col("member_casual").alias("member_type"),
        F.round("duration_min", 2).alias("duration_min"),
        F.round("distance_km", 3).alias("distance_km"),
        "started_at",
        "ended_at",
        F.col("_source_month").alias("trip_month"),    # partition = the silver/bronze file month
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

with audited(pipeline_run_id, "nb_32_gold_fact_trip", "fact_trip") as stats:
    unknown = 0
    for month in todo:
        write_partition(build_fact(month), FACT, "trip_month", month)

        fact_m = spark.table(FACT).filter(F.col("trip_month") == month)
        n_in = spark.table(TRIPS).filter(F.col("_source_month") == month).count()
        n_out = fact_m.count()
        n_unknown = fact_m.filter(f"start_station_sk = {UNKNOWN_SK} OR end_station_sk = {UNKNOWN_SK}").count()
        print(f"{month}: silver={n_in:,} fact={n_out:,} unknown station={n_unknown:,} "
              f"({n_unknown / max(n_out, 1):.1%})")
        if n_out != n_in:
            # a short_name with overlapping versions in dim_station would multiply trips
            raise RuntimeError(f"{month}: fact has {n_out:,} rows but silver has {n_in:,} — "
                               f"check dim_station for short_names shared by several stations")
        stats["rows_in"] += n_in
        stats["rows_out"] += n_out
        unknown += n_unknown
    stats["message"] = (f"months={todo}, trips_with_unknown_station={unknown}" if todo else "up to date")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

nulls = spark.table(FACT).select([
    F.sum(F.col(c).isNull().cast("int")).alias(c)
    for c in ["start_date_key", "end_date_key", "start_time_key", "start_station_sk",
              "end_station_sk", "weather_hour_key"]]).first().asDict()
print(f"NULL foreign keys: {nulls}")
display(spark.table(FACT).groupBy("trip_month").agg(
    F.count("*").alias("trips"),
    F.avg((F.col("start_station_sk") == UNKNOWN_SK).cast("int")).alias("share_unknown_start"))
    .orderBy("trip_month"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
