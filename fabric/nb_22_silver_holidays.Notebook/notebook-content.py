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

# # nb_22_silver_holidays — bronze holidays → `lh_silver.holidays`
# 
# * Types the columns: `date` → date, `global` / `fixed` → boolean, `types` / `counties` → arrays.
# * Adds `applies_to_ny`: the holiday is national (`global`) or listed for New York (`US-NY`).
#   Nager.Date also returns other states' holidays, which NYC trips should not be affected by.
# * One row per `date` (NY-relevant first; other names on that date kept in `other_names`).
# 
# The table is small, so it is rebuilt in full on every run.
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

from pyspark.sql import Window

SOURCE = "holidays"
BRONZE = tbl("holidays_raw")
SILVER = tbl("holidays", lakehouse="lh_silver")
ARR = "array<string>"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

with audited(pipeline_run_id, "nb_22_silver_holidays", SOURCE) as stats:
    src = spark.table(BRONZE)
    stats["rows_in"] = src.count()

    typed = (src.select(
                 F.to_date("date").alias("date"),
                 "local_name", "name",
                 (F.lower("global") == "true").alias("is_global"),
                 (F.lower("fixed") == "true").alias("is_fixed"),
                 F.from_json("types", ARR).alias("types"),
                 F.from_json("counties", ARR).alias("counties"),
                 "_ingested_at")
             .withColumn("applies_to_ny",
                         F.col("is_global") | F.coalesce(F.array_contains("counties", "US-NY"), F.lit(False))))

    w = Window.partitionBy("date").orderBy(F.desc("applies_to_ny"), F.desc("is_global"), "name")
    ranked = typed.withColumn("_rn", F.row_number().over(w))
    others = (ranked.filter("_rn > 1").groupBy("date")
                    .agg(F.array_sort(F.collect_set("name")).alias("other_names")))
    silver = (ranked.filter("_rn = 1").drop("_rn")
                    .join(others, "date", "left")
                    .withColumn("other_names", F.array_except("other_names", F.array("name")))
                    .withColumn("other_names", F.when(F.size("other_names") > 0, F.col("other_names")))
                    .withColumn("year", F.year("date")))

    (silver.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
           .saveAsTable(SILVER))
    stats["rows_out"] = spark.table(SILVER).count()
    stats["message"] = f"dates={stats['rows_out']}"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(spark.table(SILVER).filter("applies_to_ny").orderBy("date"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
