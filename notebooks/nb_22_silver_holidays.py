# %% [markdown]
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

# %% [parameters]
pipeline_run_id = "manual"

# %%
%run nb_00_common

# %%
from pyspark.sql import Window

SOURCE = "holidays"
BRONZE = tbl("holidays_raw")
SILVER = tbl("holidays", lakehouse="lh_silver")
ARR = "array<string>"

# %%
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

# %%
display(spark.table(SILVER).filter("applies_to_ny").orderBy("date"))
