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

# # nb_40_freshness_check — fail the daily run if the data is stale or dirty
# 
# Runs at the end of `pl_daily_run`, after the gold notebooks. It raises an error (so the
# pipeline run fails and the alert email goes out) when either check fails:
# 
# 1. **Freshness:** the newest `_source_month` in `lh_silver.trips` is more than
#    `max_months_behind` months before the current month. Citi Bike publishes each month's file
#    some weeks after it ends, so being 1–2 months behind is normal.
# 2. **Quarantine rate:** in the newest month, quarantined rows / (clean + quarantined rows) is
#    above `max_quarantine_pct`.
# 
# Like every other notebook, it writes a Succeeded / Failed row to `etl_run_log`.
# 
# Default lakehouse: `lh_bronze`.

# PARAMETERS CELL ********************

pipeline_run_id = "manual"
max_months_behind = 2
max_quarantine_pct = 2.0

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

SOURCE = "freshness_check"
TRIPS = tbl("trips", lakehouse="lh_silver")
QUARANTINE = tbl("trips_quarantine", lakehouse="lh_silver")

def month_index(yyyy_mm):
    y, m = map(int, yyyy_mm.split("-"))
    return y * 12 + m

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

with audited(pipeline_run_id, "nb_40_freshness_check", SOURCE) as stats:
    newest = spark.table(TRIPS).agg(F.max("_source_month")).first()[0]
    if newest is None:
        raise RuntimeError(f"{TRIPS} is empty")

    today = _utcnow()
    behind = (today.year * 12 + today.month) - month_index(newest)

    n_ok = spark.table(TRIPS).filter(F.col("_source_month") == newest).count()
    n_bad = spark.table(QUARANTINE).filter(F.col("_source_month") == newest).count()
    pct = 100.0 * n_bad / (n_ok + n_bad) if (n_ok + n_bad) else 0.0

    stats["rows_in"] = n_ok + n_bad
    stats["rows_out"] = n_ok
    stats["rows_quarantined"] = n_bad
    stats["message"] = (f"newest_month={newest}, months_behind={behind}, "
                        f"quarantine_pct={pct:.2f}")
    print(stats["message"])

    problems = []
    if behind > max_months_behind:
        problems.append(f"newest trip month {newest} is {behind} months old "
                        f"(limit {max_months_behind})")
    if pct > max_quarantine_pct:
        problems.append(f"{newest}: {pct:.2f}% of rows quarantined (limit {max_quarantine_pct}%)")
    if problems:
        raise RuntimeError("; ".join(problems))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
