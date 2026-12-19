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
# META     },
# META     "warehouse": {
# META       "known_warehouses": []
# META     }
# META   }
# META }

# MARKDOWN ********************

# # nb_21_silver_weather — bronze hourly weather → `lh_silver.weather_hourly`
# 
# * Picks up bronze rows ingested since the last run (`_ingested_at` > latest in silver).
# * Renames/types the columns, converts `time` (NYC local time) to a timestamp and adds
#   `weather_hour_key` (yyyyMMddHH, the join key to trips), `precip_category` and `temp_band`.
# * Bronze batches can overlap, so rows are de-duplicated on `time` (latest ingest wins) and
#   **MERGEd** into silver: one row per hour, re-runs never duplicate.
# 
# Default lakehouse: `lh_bronze`.

# PARAMETERS CELL ********************

pipeline_run_id = "manual"
full_reload = False   # True = rebuild from all of bronze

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
from pyspark.sql import Window

SOURCE = "weather_hourly"
BRONZE = tbl("weather_hourly_raw")
SILVER = tbl("weather_hourly", lakehouse="lh_silver")

# bronze column -> silver column (all doubles except weather_code)
RENAMES = {
    "temperature_2m": "temp_c",
    "apparent_temperature": "apparent_temp_c",
    "relative_humidity_2m": "humidity_pct",
    "precipitation": "precip_mm",
    "rain": "rain_mm",
    "snowfall": "snowfall_cm",
    "snow_depth": "snow_depth_m",
    "cloud_cover": "cloud_cover_pct",
    "wind_speed_10m": "wind_kmh",
    "wind_gusts_10m": "wind_gust_kmh",
}

def null_nan(c):
    """pandas leaves missing values as NaN in bronze; silver uses NULL."""
    return F.when(F.isnan(F.col(c)), F.lit(None)).otherwise(F.col(c))

def to_silver(df):
    cols = [null_nan(b).cast("double").alias(s) for b, s in RENAMES.items() if b in df.columns]
    ts = F.to_timestamp("time", "yyyy-MM-dd'T'HH:mm")
    out = (df.select(
                ts.alias("weather_time"),
                *cols,
                null_nan("weather_code").cast("int").alias("weather_code"),
                "latitude", "longitude", "timezone", "_ingested_at", "_batch_id")
             .withColumn("weather_hour_key", F.date_format("weather_time", "yyyyMMddHH").cast("int"))
             .withColumn("weather_date", F.to_date("weather_time")))
    # precipitation intensity (mm/h): standard light / moderate / heavy thresholds
    out = out.withColumn("precip_category",
        F.when(F.col("precip_mm").isNull(), None)
         .when(F.col("precip_mm") == 0, "dry")
         .when(F.col("precip_mm") < 2.5, "light")
         .when(F.col("precip_mm") < 7.6, "moderate")
         .otherwise("heavy"))
    out = out.withColumn("temp_band",
        F.when(F.col("temp_c").isNull(), None)
         .when(F.col("temp_c") < 0, "freezing (<0°C)")
         .when(F.col("temp_c") < 10, "cold (0–10°C)")
         .when(F.col("temp_c") < 20, "mild (10–20°C)")
         .when(F.col("temp_c") < 28, "warm (20–28°C)")
         .otherwise("hot (≥28°C)"))
    # one row per hour: the most recently ingested version wins
    w = Window.partitionBy("weather_hour_key").orderBy(F.desc("_ingested_at"))
    return out.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

with audited(pipeline_run_id, "nb_21_silver_weather", SOURCE) as stats:
    src = spark.table(BRONZE)
    exists = spark.catalog.tableExists(SILVER)
    if exists and not full_reload:
        since = spark.table(SILVER).agg(F.max("_ingested_at")).first()[0]
        if since is not None:
            src = src.filter(F.col("_ingested_at") > F.lit(since))
    stats["rows_in"] = src.count()

    if stats["rows_in"] == 0:
        stats["message"] = "up to date"
    else:
        new = to_silver(src)
        if not exists or full_reload:
            new.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
               .saveAsTable(SILVER)
        else:
            (DeltaTable.forName(spark, SILVER).alias("t")
                .merge(new.alias("s"), "t.weather_hour_key = s.weather_hour_key")
                .whenMatchedUpdateAll(condition="s._ingested_at >= t._ingested_at")
                .whenNotMatchedInsertAll()
                .execute())
        stats["rows_out"] = spark.table(SILVER).count()
        stats["message"] = f"hours in silver={stats['rows_out']}"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(spark.table(SILVER).groupBy("precip_category").count().orderBy("precip_category"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
