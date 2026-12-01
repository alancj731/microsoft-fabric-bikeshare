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

# # nb_00_common — shared helpers
# 
# Included by every other notebook with `%run nb_00_common`. Defines:
# 
# * table/path helpers (`tbl`, `FILES_ROOT`, `SPARK_FILES_ROOT`)
# * a resilient HTTP session (`http`) and `stream_download` for large files
# * metadata helpers (`get_config`, `get_options`, `set_watermark`)
# * idempotent writes (`write_partition`)
# * run auditing (`log_run`, `audited`)
# 
# **Requirement:** attach `lh_bronze` as the default lakehouse of the calling notebook.

# CELL ********************

import datetime as dt
import json
import os
import shutil
import tempfile
import uuid
import zipfile
from contextlib import contextmanager

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from pyspark.sql import functions as F, types as T

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Names and paths

# CELL ********************

BRONZE_LH = "lh_bronze"

# Set to True if your lakehouses were created with "Lakehouse schemas" enabled
# (tables are then addressed as lakehouse.schema.table).
USE_SCHEMAS = True

def tbl(name, lakehouse=BRONZE_LH, schema="dbo"):
    """Fully qualified table name, e.g. tbl('etl_run_log') -> 'lh_bronze.etl_run_log'."""
    return f"{lakehouse}.{schema}.{name}" if USE_SCHEMAS else f"{lakehouse}.{name}"

# Local file API path and Spark path of the default lakehouse's Files area.
# The environment variables only exist for local testing outside Fabric.
FILES_ROOT = os.environ.get("BIKESHARE_FILES_ROOT", "/lakehouse/default/Files")

SPARK_FILES_ROOT = os.environ.get("BIKESHARE_SPARK_FILES_ROOT", "Files")

if not os.path.isdir(FILES_ROOT):
    raise RuntimeError(
        f"{FILES_ROOT} not found — attach '{BRONZE_LH}' as this notebook's default lakehouse.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## HTTP

# CELL ********************

def _make_session():
    s = requests.Session()
    retry = Retry(total=5, backoff_factor=2, status_forcelist=[429, 500, 502, 503, 504],
                  allowed_methods=["GET", "HEAD"])
    s.mount("https://", HTTPAdapter(max_retries=retry))
    s.headers["User-Agent"] = "fabric-bikeshare-demo/1.0"
    return s

http = _make_session()

def get_json(url, params=None, timeout=120):
    r = http.get(url, params=params, timeout=timeout)
    r.raise_for_status()
    return r.json()

def stream_download(url, dest_path, chunk_mb=16):
    """Stream a (large) file to disk. Returns False if the file does not exist (403/404)."""
    with http.get(url, stream=True, timeout=600) as r:
        if r.status_code in (403, 404):
            return False
        r.raise_for_status()
        with open(dest_path, "wb") as f:
            for chunk in r.iter_content(chunk_size=chunk_mb * 1024 * 1024):
                f.write(chunk)
    return True

def extract_csvs(zip_path, target_dir):
    """Extract every CSV in a zip (flattened, ignoring __MACOSX) into target_dir.
    target_dir is emptied first so re-runs are idempotent. Returns extracted file names."""
    shutil.rmtree(target_dir, ignore_errors=True)
    os.makedirs(target_dir, exist_ok=True)
    names = []
    with zipfile.ZipFile(zip_path) as z:
        for info in z.infolist():
            base = os.path.basename(info.filename)
            if info.is_dir() or "__MACOSX" in info.filename or not base.lower().endswith(".csv"):
                continue
            with z.open(info) as src, open(os.path.join(target_dir, base), "wb") as dst:
                shutil.copyfileobj(src, dst, length=16 * 1024 * 1024)
            names.append(base)
    return names

def write_text(rel_path, text):
    """Write a text file under the default lakehouse Files area (rel_path like 'raw/x/y.json')."""
    path = os.path.join(FILES_ROOT, rel_path)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        f.write(text)
    return path

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Metadata (ingestion_config)

# CELL ********************

def get_config(source):
    row = spark.table(tbl("ingestion_config")).filter(F.col("source") == source).first()
    if row is None:
        raise ValueError(f"source '{source}' not found in {tbl('ingestion_config')} — run nb_01_setup_config")
    return row

def get_options(cfg):
    return json.loads(cfg.options or "{}")

def set_watermark(source, value, attempts=5):
    """Advance a source's watermark. Retries on Delta concurrent-update conflicts, which can happen
    when the pipeline runs several ingestion notebooks in parallel."""
    import time
    for attempt in range(1, attempts + 1):
        try:
            spark.sql(f"""
                UPDATE {tbl('ingestion_config')}
                SET watermark = '{value}', updated_at = current_timestamp()
                WHERE source = '{source}'
            """)
            return
        except Exception as e:
            if "Concurrent" not in str(e) or attempt == attempts:
                raise
            time.sleep(2 ** attempt)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Idempotent writes

# CELL ********************

def write_partition(df, table, partition_col, value):
    """Replace one partition (partition_col = value) of a Delta table, creating it if needed.
    Re-running a load for the same value never duplicates rows."""
    writer = (df.write.format("delta").partitionBy(partition_col)
                .option("mergeSchema", "true"))
    if spark.catalog.tableExists(table):
        writer.mode("overwrite").option("replaceWhere", f"{partition_col} = '{value}'").saveAsTable(table)
    else:
        writer.mode("overwrite").saveAsTable(table)

def sanitize_columns(df):
    """lower_snake_case column names (Delta rejects spaces and some characters)."""
    for c in df.columns:
        clean = "".join(ch if ch.isalnum() else "_" for ch in c.strip().lower()).strip("_")
        if clean != c:
            df = df.withColumnRenamed(c, clean)
    return df

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Run auditing (etl_run_log)

# CELL ********************

RUN_LOG_SCHEMA = T.StructType([
    T.StructField("log_id", T.StringType()),
    T.StructField("pipeline_run_id", T.StringType()),
    T.StructField("notebook", T.StringType()),
    T.StructField("source", T.StringType()),
    T.StructField("status", T.StringType()),
    T.StructField("rows_in", T.LongType()),
    T.StructField("rows_out", T.LongType()),
    T.StructField("rows_quarantined", T.LongType()),
    T.StructField("message", T.StringType()),
    T.StructField("started_at", T.TimestampType()),
    T.StructField("ended_at", T.TimestampType()),
])

def _utcnow():
    return dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)

def log_run(pipeline_run_id, notebook, source, status, rows_in=0, rows_out=0,
            rows_quarantined=0, message="", started_at=None):
    row = (str(uuid.uuid4()), str(pipeline_run_id), notebook, source, status,
           int(rows_in), int(rows_out), int(rows_quarantined), str(message)[:4000],
           started_at or _utcnow(), _utcnow())
    (spark.createDataFrame([row], RUN_LOG_SCHEMA)
          .write.format("delta").mode("append").saveAsTable(tbl("etl_run_log")))

@contextmanager
def audited(pipeline_run_id, notebook, source):
    """Wrap a load: logs Succeeded with the collected stats, or Failed with the error (then re-raises).

        with audited(pipeline_run_id, "nb_x", "src") as stats:
            stats["rows_in"] = ...
    """
    started = _utcnow()
    stats = {"rows_in": 0, "rows_out": 0, "rows_quarantined": 0, "message": ""}
    try:
        yield stats
    except Exception as e:
        log_run(pipeline_run_id, notebook, source, "Failed", message=repr(e), started_at=started,
                **{k: v for k, v in stats.items() if k != "message"})
        raise
    log_run(pipeline_run_id, notebook, source, "Succeeded", started_at=started, **stats)
    print(f"[{source}] Succeeded: {stats}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
