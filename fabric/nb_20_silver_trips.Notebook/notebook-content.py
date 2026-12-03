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

# # nb_20_silver_trips — bronze trips → typed, validated silver
# 
# For each `_source_month` in `lh_bronze.citibike_trips_raw` that silver has not seen yet
# (or that is listed in `reprocess_months`):
# 
# 1. `clean_trips` types the columns, derives `duration_min`, `distance_km`, `trip_date` and
#    drops duplicate `ride_id`s.
# 2. `apply_rules(TRIP_RULES)` splits rows into valid → `lh_silver.trips` and failed →
#    `lh_silver.trips_quarantine` (with the list of failed rules in `_failed_rules`).
# 3. Per-rule failure counts go to `lh_silver.dq_metrics`.
# 
# All three tables are partitioned by `_source_month` and each month's partition is **replaced**
# on re-run, so the notebook is idempotent.
# 
# Needs: the `bikeshare` wheel (environment `env_bikeshare`) and `lh_bronze` as default lakehouse
# (`lh_silver` must be in the same workspace).

# PARAMETERS CELL ********************

pipeline_run_id = "manual"
reprocess_months = ""   # e.g. "2026-03,2026-04" to rebuild months already in silver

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

from bikeshare.transforms import clean_trips
from bikeshare.dq import apply_rules, TRIP_RULES

SOURCE = "citibike_trips"
BRONZE = tbl("citibike_trips_raw")
SILVER = tbl("trips", lakehouse="lh_silver")
QUARANTINE = tbl("trips_quarantine", lakehouse="lh_silver")
DQ_METRICS = tbl("dq_metrics", lakehouse="lh_silver")

def months_in(table):
    if not spark.catalog.tableExists(table):
        return set()
    return {r[0] for r in spark.table(table).select("_source_month").distinct().collect()}

bronze_months = months_in(BRONZE)
done = months_in(SILVER) | months_in(QUARANTINE)
redo = {m.strip() for m in reprocess_months.split(",") if m.strip()}
todo = sorted((bronze_months - done) | (redo & bronze_months))
print(f"bronze months: {len(bronze_months)}, already in silver: {len(done)}, to process: {todo}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

with audited(pipeline_run_id, "nb_20_silver_trips", SOURCE) as stats:
    dupes = 0
    for month in todo:
        src = spark.table(BRONZE).filter(F.col("_source_month") == month)
        cleaned = clean_trips(src).cache()   # used twice: valid + quarantine
        valid, bad = apply_rules(cleaned, TRIP_RULES)

        write_partition(valid, SILVER, "_source_month", month)
        write_partition(bad.withColumn("_quarantined_at", F.current_timestamp()),
                        QUARANTINE, "_source_month", month)
        cleaned.unpersist()

        metrics = (spark.table(QUARANTINE).filter(F.col("_source_month") == month)
                   .select("_source_month", F.explode("_failed_rules").alias("rule"))
                   .groupBy("_source_month", "rule").count()
                   .withColumn("pipeline_run_id", F.lit(pipeline_run_id))
                   .withColumn("measured_at", F.current_timestamp()))
        write_partition(metrics, DQ_METRICS, "_source_month", month)

        # count from the written tables, not the DataFrames (avoids recomputing the transforms)
        n_in = src.count()
        n_ok = spark.table(SILVER).filter(F.col("_source_month") == month).count()
        n_bad = spark.table(QUARANTINE).filter(F.col("_source_month") == month).count()
        dupes += n_in - n_ok - n_bad
        print(f"{month}: in={n_in:,} silver={n_ok:,} quarantined={n_bad:,} "
              f"duplicates dropped={n_in - n_ok - n_bad:,}")

        stats["rows_in"] += n_in
        stats["rows_out"] += n_ok
        stats["rows_quarantined"] += n_bad

    stats["message"] = f"months={todo}, duplicates_dropped={dupes}" if todo else "up to date"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(spark.table(DQ_METRICS).orderBy(F.desc("_source_month"), F.desc("count")))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
