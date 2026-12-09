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

# # nb_34_gold_report_prep — report-only tables → `lh_gold`
# 
# A Direct Lake semantic model built from `lh_gold` sees **only `lh_gold`**, and it cannot have
# calculated columns. This notebook adds the gold tables Phase 5 needs:
# 
# | Table | Grain | Purpose |
# |---|---|---|
# | `dim_weather_hour` | hour | weather attributes for `fact_trip[weather_hour_key]`, with sort columns |
# | `dim_region` | GBFS region | readable region names (`dim_station[region_id]` → name) |
# | `rls_user_region` | user × region | row-level-security mapping (`USERPRINCIPALNAME()` → regions) |
# 
# `etl_run_log` (lh_bronze) and `dq_metrics` (lh_silver) are brought in with **OneLake shortcuts**
# instead (guide step 5.1), so they stay live without copying.
# 
# All three tables are small and rebuilt in full every run. Default lakehouse: `lh_bronze`.
# Run after `nb_21_silver_weather` and `nb_31_gold_dim_station`.

# PARAMETERS CELL ********************

pipeline_run_id = "manual"
# RLS mapping as JSON: {"user@tenant.onmicrosoft.com": ["71", "70"], ...}
# "*" = all regions. Users not listed see nothing when the Region role applies to them.
rls_map = '{"jian@winnipegitgroup.onmicrosoft.com": ["71"]}'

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

WEATHER = tbl("weather_hourly", lakehouse="lh_silver")
DIM_STATION = tbl("dim_station", lakehouse="lh_gold")
DIM_WEATHER = tbl("dim_weather_hour", lakehouse="lh_gold")
DIM_REGION = tbl("dim_region", lakehouse="lh_gold")
RLS = tbl("rls_user_region", lakehouse="lh_gold")

def overwrite(df, table):
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(table)
    return spark.table(table).count()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## dim_weather_hour
# 
# Columns from `lh_silver.weather_hourly`, plus sort keys (Direct Lake cannot add calculated
# columns, and Power BI needs a sort-by column to order the bands logically).

# CELL ********************

PRECIP_ORDER = ["dry", "light", "moderate", "heavy", "unknown"]
TEMP_ORDER = ["freezing (<0°C)", "cold (0–10°C)", "mild (10–20°C)", "warm (20–28°C)", "hot (≥28°C)",
              "unknown"]

def sort_key(col, order):
    expr = F.lit(len(order))
    for i, v in reversed(list(enumerate(order, start=1))):
        expr = F.when(F.col(col) == v, F.lit(i)).otherwise(expr)
    return expr

with audited(pipeline_run_id, "nb_34_gold_report_prep", "dim_weather_hour") as stats:
    w = (spark.table(WEATHER)
              .select("weather_hour_key", "weather_time", "weather_date",
                      F.hour("weather_time").alias("hour"),
                      "temp_c", "apparent_temp_c", "humidity_pct", "precip_mm", "rain_mm",
                      "snowfall_cm", "cloud_cover_pct", "wind_kmh", "wind_gust_kmh", "weather_code",
                      F.coalesce("precip_category", F.lit("unknown")).alias("precip_category"),
                      F.coalesce("temp_band", F.lit("unknown")).alias("temp_band"))
              .withColumn("precip_sort", sort_key("precip_category", PRECIP_ORDER))
              .withColumn("temp_band_sort", sort_key("temp_band", TEMP_ORDER))
              .withColumn("is_wet", F.col("precip_category").isin("light", "moderate", "heavy")))
    stats["rows_out"] = overwrite(w, DIM_WEATHER)
    dupes = spark.table(DIM_WEATHER).groupBy("weather_hour_key").count().filter("count > 1").count()
    if dupes:
        raise RuntimeError(f"dim_weather_hour has {dupes} duplicate weather_hour_key values")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## dim_region
# 
# Region names come from the GBFS `system_regions` feed (same discovery URL as the station feed).
# Every `region_id` used in `dim_station` gets a row, even if the feed no longer lists it.

# CELL ********************

def gbfs_regions():
    try:
        cfg = get_config("station_information")
        lang = get_options(cfg).get("language", "en")
        feeds = get_json(cfg.url_template)["data"]
        feeds = (feeds.get(lang) or next(iter(feeds.values())))["feeds"]
        url = next(f["url"] for f in feeds if f["name"] == "system_regions")
        return {str(r["region_id"]): r["name"] for r in get_json(url)["data"]["regions"]}
    except Exception as e:                       # names are cosmetic: never fail the run for them
        print(f"system_regions not available ({e}) — using 'Region <id>'")
        return {}

with audited(pipeline_run_id, "nb_34_gold_report_prep", "dim_region") as stats:
    names = gbfs_regions()
    used = {r[0] for r in spark.table(DIM_STATION).select("region_id")
                                 .where("region_id IS NOT NULL").distinct().collect()}
    rows = [(rid, names.get(rid, f"Region {rid}")) for rid in sorted(used | set(names))]
    stats["rows_out"] = overwrite(
        spark.createDataFrame(rows, "region_id string, region_name string"), DIM_REGION)
    stats["message"] = f"regions={len(rows)}, named={len(names)}"

display(spark.table(DIM_REGION))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## rls_user_region
# 
# Mapping table for the `Region` role. Keep it in sync with `rls_map` (pipeline parameter).

# CELL ********************

with audited(pipeline_run_id, "nb_34_gold_report_prep", "rls_user_region") as stats:
    mapping = {upn: [r] if isinstance(r, str) else list(r)
               for upn, r in json.loads(rls_map or "{}").items()}
    all_regions = [r[0] for r in spark.table(DIM_REGION).select("region_id").collect()]
    rows = [(upn.lower(), str(rid))
            for upn, regions in mapping.items()
            for rid in (all_regions if "*" in regions else regions)]
    stats["rows_out"] = overwrite(
        spark.createDataFrame(rows, "user_upn string, region_id string"), RLS)
    unknown = sorted({rid for _, rid in rows} - set(all_regions))
    if unknown:
        print(f"WARNING: rls_map uses region ids not in dim_region: {unknown}")

display(spark.table(RLS))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

-- %%sql
-- SELECT r.region_id, r.region_name, count(s.station_id) AS stations
-- FROM lh_gold.dbo.dim_region r
-- LEFT JOIN lh_gold.dbo.dim_station s ON s.region_id = r.region_id AND s.is_current
-- GROUP BY 1, 2 ORDER BY 3 DESC

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
