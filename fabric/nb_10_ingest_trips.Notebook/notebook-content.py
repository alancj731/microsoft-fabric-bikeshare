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

# # nb_10_ingest_trips — Citi Bike trip history → bronze
# 
# Incremental, resumable, idempotent:
# 
# 1. Reads the watermark (last loaded month) from `ingestion_config`.
# 2. For each next month (up to `max_months`): streams the zip (0.2–1 GB) to local disk,
#    extracts the CSV parts to `Files/raw/citibike/<yyyymm>/`, loads them into
#    `citibike_trips_raw` (partition `_source_month`, replaced on re-run), then advances the watermark.
# 3. Stops quietly at the first month that is not published yet.
# 
# All columns stay **strings** in bronze; typing happens in silver.
# 
# Default lakehouse: `lh_bronze`.

# PARAMETERS CELL ********************

pipeline_run_id = "manual"
max_months = 0          # 0 = use options.max_months_per_run from ingestion_config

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

SOURCE = "citibike_trips"
TARGET = tbl("citibike_trips_raw")

def add_months(d, n):
    y, m = divmod(d.month - 1 + n, 12)
    return dt.date(d.year + y, m + 1, 1)

cfg = get_config(SOURCE)
opts = get_options(cfg)
limit = int(max_months) or int(opts.get("max_months_per_run", 2))
last_loaded = dt.date.fromisoformat(cfg.watermark + "-01")
current_month = dt.date.today().replace(day=1)
print(f"watermark={cfg.watermark}, loading up to {limit} month(s)")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

with audited(pipeline_run_id, "nb_10_ingest_trips", SOURCE) as stats:
    loaded = []
    for i in range(1, limit + 1):
        month = add_months(last_loaded, i)
        if month >= current_month:
            print(f"{month:%Y-%m}: current month is never published yet — stop")
            break
        yyyymm, period = month.strftime("%Y%m"), month.strftime("%Y-%m")
        url = cfg.url_template.format(yyyymm=yyyymm)

        # 1) download + extract (zip goes to local temp disk, CSVs to OneLake)
        with tempfile.TemporaryDirectory() as tmp:
            zip_path = os.path.join(tmp, f"{yyyymm}.zip")
            print(f"{period}: downloading {url}")
            if not stream_download(url, zip_path):
                print(f"{period}: not published yet — stop")
                break
            print(f"{period}: {os.path.getsize(zip_path) / 1e6:.0f} MB downloaded")
            files = extract_csvs(zip_path, f"{FILES_ROOT}/raw/citibike/{yyyymm}")
        if not files:
            raise RuntimeError(f"{period}: zip contained no CSV files")
        print(f"{period}: extracted {files}")

        # 2) load as strings, add lineage columns, replace this month's partition
        df = (spark.read.option("header", True).option("inferSchema", False)
                   .csv(f"{SPARK_FILES_ROOT}/raw/citibike/{yyyymm}/*.csv"))
        df = (sanitize_columns(df)
              .withColumn("_source_file", F.col("_metadata.file_name"))
              .withColumn("_ingested_at", F.current_timestamp())
              .withColumn("_pipeline_run_id", F.lit(pipeline_run_id))
              .withColumn("_source_month", F.lit(period)))
        write_partition(df, TARGET, "_source_month", period)

        n = spark.table(TARGET).filter(F.col("_source_month") == period).count()
        print(f"{period}: {n:,} rows in {TARGET}")

        # 3) advance watermark per month → a failure later in the loop keeps earlier months
        set_watermark(SOURCE, period)
        stats["rows_in"] += n
        stats["rows_out"] += n
        loaded.append(period)

    stats["message"] = f"months={loaded}" if loaded else "up to date"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
