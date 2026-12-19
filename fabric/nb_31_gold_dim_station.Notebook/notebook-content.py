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

# # nb_31_gold_dim_station — SCD Type 2 station dimension → `lh_gold.dim_station`
# 
# Built from the daily snapshots in `lh_silver.station_snapshot`, **one snapshot at a time, in date
# order**, so no change is missed even if the notebook did not run for a few days.
# 
# For each snapshot date `d`, a single Delta `MERGE`:
# 
# | Case | Action |
# |---|---|
# | new station | insert a version, `valid_from = d` |
# | tracked attributes changed | close the current version (`valid_to = d`), insert a new one from `d` |
# | unchanged | only `last_seen_date = d` |
# | station no longer in the feed | close the current version (`valid_to = d`) |
# 
# * Tracked attributes (`TRACKED`): `short_name`, `name`, `lat`, `lon`, `capacity`, `region_id`.
#   `lat`/`lon` are compared rounded to 5 decimals (~1 m) so GPS jitter does not create versions.
# * Validity is **[valid_from, valid_to)** in dates; the current version has `valid_to = 9999-12-31`.
#   The very first load starts at `1900-01-01`, so trips older than the first snapshot still match.
# * `station_sk` is a stable integer key (hash of `station_id` + `valid_from`).
#   `station_sk = -1` is the **unknown** member, for trips whose station is not in GBFS.
# 
# Trips join on `short_name` (= trips' `start_station_id`) and
# `trip_date >= valid_from AND trip_date < valid_to`.
# 
# Default lakehouse: `lh_bronze`.


# PARAMETERS CELL ********************

pipeline_run_id = "manual"
full_reload = False   # True = drop and rebuild the history from every snapshot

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

from delta.tables import DeltaTable

SNAPSHOTS = tbl("station_snapshot", lakehouse="lh_silver")
DIM = tbl("dim_station", lakehouse="lh_gold")

TRACKED = ["short_name", "name", "lat", "lon", "capacity", "region_id"]
EXTRA = ["station_type", "has_kiosk"]          # copied onto each version, not tracked
FIRST_DAY = dt.date(1900, 1, 1)
END_OF_TIME = dt.date(9999, 12, 31)
DIM_COLS = ["station_sk", "station_id", *TRACKED, *EXTRA, "attr_hash",
            "valid_from", "valid_to", "is_current", "last_seen_date"]

def attr_hash():
    parts = [F.round(F.col(c), 5).cast("string") if c in ("lat", "lon") else F.col(c).cast("string")
             for c in TRACKED]
    return F.sha2(F.concat_ws("||", *[F.coalesce(p, F.lit("<null>")) for p in parts]), 256)

def station_sk(valid_from_col):
    return F.xxhash64(F.col("station_id"), valid_from_col.cast("string"))

def snapshot(d):
    return (spark.table(SNAPSHOTS).filter(F.col("snapshot_date") == F.lit(d))
                 .select("station_id", *TRACKED, *EXTRA, "snapshot_date")
                 .withColumn("attr_hash", attr_hash()))

def unknown_member():
    row = {c: None for c in DIM_COLS}
    row.update(station_sk=-1, station_id="-1", short_name="-1", name="Unknown station",
               attr_hash="unknown", valid_from=FIRST_DAY, valid_to=END_OF_TIME, is_current=True)
    return spark.createDataFrame([tuple(row[c] for c in DIM_COLS)], dim_schema)

dim_schema = ("station_sk bigint, station_id string, short_name string, name string, lat double, "
              "lon double, capacity int, region_id string, station_type string, has_kiosk boolean, "
              "attr_hash string, valid_from date, valid_to date, is_current boolean, last_seen_date date")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

if full_reload:
    spark.sql(f"DROP TABLE IF EXISTS {DIM}")

all_dates = sorted(r[0] for r in spark.table(SNAPSHOTS).select("snapshot_date").distinct().collect())
last_done = (spark.table(DIM).agg(F.max("last_seen_date")).first()[0]
             if spark.catalog.tableExists(DIM) else None)
todo = [d for d in all_dates if last_done is None or d > last_done]
print(f"snapshots: {len(all_dates)}, last processed: {last_done}, to process: {todo}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def initial_load(d):
    """First snapshot ever: every station gets one version valid since FIRST_DAY."""
    first = (snapshot(d)
             .withColumn("valid_from", F.lit(FIRST_DAY))
             .withColumn("station_sk", station_sk(F.col("valid_from")))
             .withColumn("valid_to", F.lit(END_OF_TIME))
             .withColumn("is_current", F.lit(True))
             .withColumn("last_seen_date", F.col("snapshot_date"))
             .select(*DIM_COLS))
    (first.unionByName(unknown_member())
          .write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(DIM))

def apply_snapshot(d):
    src = snapshot(d)
    tgt = DeltaTable.forName(spark, DIM)
    current = tgt.toDF().filter("is_current AND station_sk <> -1")

    # changed stations need two actions: close the old version AND insert a new one.
    # MERGE does one action per source row, so they are sent twice: once keyed on station_id
    # (matches → close), once with a NULL key (never matches → insert).
    changed = (src.alias("s").join(current.alias("t"), "station_id")
                  .filter("s.attr_hash <> t.attr_hash").select("s.*"))
    staged = (src.withColumn("merge_key", F.col("station_id"))
                 .unionByName(changed.withColumn("merge_key", F.lit(None).cast("string"))))

    insert_values = {c: f"s.{c}" for c in ["station_id", *TRACKED, *EXTRA, "attr_hash"]}
    insert_values.update({
        "station_sk": "xxhash64(s.station_id, cast(s.snapshot_date as string))",
        "valid_from": "s.snapshot_date",
        "valid_to": f"date'{END_OF_TIME}'",
        "is_current": "true",
        "last_seen_date": "s.snapshot_date",
    })

    (tgt.alias("t")
        .merge(staged.alias("s"), "t.station_id = s.merge_key AND t.is_current AND t.station_sk <> -1")
        .whenMatchedUpdate(condition="t.attr_hash <> s.attr_hash",            # changed → close
                           set={"is_current": "false", "valid_to": "s.snapshot_date"})
        .whenMatchedUpdate(set={"last_seen_date": "s.snapshot_date"})         # unchanged
        .whenNotMatchedInsert(values=insert_values)                          # new / new version
        .whenNotMatchedBySourceUpdate(condition="t.is_current AND t.station_sk <> -1",
                                      set={"is_current": "false",            # gone from feed
                                           "valid_to": f"date'{d}'"})
        .execute())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

with audited(pipeline_run_id, "nb_31_gold_dim_station", "dim_station") as stats:
    for d in todo:
        before = spark.table(DIM).count() if spark.catalog.tableExists(DIM) else 0
        if before == 0:
            initial_load(d)
        else:
            apply_snapshot(d)
        dim = spark.table(DIM)
        n_snap = spark.table(SNAPSHOTS).filter(F.col("snapshot_date") == F.lit(d)).count()
        print(f"{d}: snapshot={n_snap:,} versions={dim.count():,} (+{dim.count() - before:,}) "
              f"current={dim.filter('is_current AND station_sk <> -1').count():,}")
        stats["rows_in"] += n_snap

    dim = spark.table(DIM)
    stats["rows_out"] = dim.count()
    stats["message"] = f"snapshots={[str(d) for d in todo]}" if todo else "up to date"

    # the SCD2 invariants — fail loudly instead of feeding gold a broken dimension
    bad = {
        "several current versions per station":
            dim.filter("is_current").groupBy("station_id").count().filter("count > 1").count(),
        "duplicate station_sk": dim.groupBy("station_sk").count().filter("count > 1").count(),
        "valid_from >= valid_to": dim.filter("valid_from >= valid_to").count(),
    }
    if any(bad.values()):
        raise RuntimeError(f"dim_station invariants broken: {bad}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

dupes = (spark.table(DIM).filter("is_current AND station_sk <> -1")
              .groupBy("short_name").count().filter("count > 1"))
print(f"short_names shared by several current stations (trip joins would duplicate): {dupes.count()}")
display(spark.table(DIM).groupBy("is_current").count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
