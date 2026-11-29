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
# META     "warehouse": {
# META       "known_warehouses": []
# META     }
# META   }
# META }

# MARKDOWN ********************

# # nb_12_ingest_holidays — Nager.Date public holidays → bronze
# 
# Loads every year after the watermark up to `current year + years_ahead`
# into `holidays_raw` (partition `_year`, replaced on re-run).
# The current year is always re-loaded so late changes are picked up.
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

SOURCE = "holidays"
TARGET = tbl("holidays_raw")

cfg = get_config(SOURCE)
opts = get_options(cfg)
country = opts.get("country", "US")
this_year = dt.date.today().year
first = min(int(cfg.watermark) + 1, this_year)
last = this_year + int(opts.get("years_ahead", 1))
years = list(range(first, last + 1))
print(f"watermark={cfg.watermark} → years {years}")

HOLIDAY_SCHEMA = T.StructType([T.StructField(c, T.StringType()) for c in
    ["date", "local_name", "name", "country_code", "fixed", "global", "counties", "launch_year", "types"]])

def _s(v):
    """Bronze keeps strings; lists/dicts become JSON."""
    return None if v is None else (json.dumps(v) if isinstance(v, (list, dict)) else str(v))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

with audited(pipeline_run_id, "nb_12_ingest_holidays", SOURCE) as stats:
    done = []
    for year in years:
        r = http.get(cfg.url_template.format(year=year, country=country), timeout=60)
        if r.status_code in (204, 404):
            print(f"{year}: no data")
            continue
        r.raise_for_status()
        items = r.json()
        write_text(f"raw/holidays/{country}_{year}.json", json.dumps(items))

        rows = [(_s(h.get("date")), _s(h.get("localName")), _s(h.get("name")), _s(h.get("countryCode")),
                 _s(h.get("fixed")), _s(h.get("global")), _s(h.get("counties")),
                 _s(h.get("launchYear")), _s(h.get("types"))) for h in items]
        df = (spark.createDataFrame(rows, HOLIDAY_SCHEMA)
                   .withColumn("_ingested_at", F.current_timestamp())
                   .withColumn("_pipeline_run_id", F.lit(pipeline_run_id))
                   .withColumn("_year", F.lit(str(year))))
        write_partition(df, TARGET, "_year", str(year))
        stats["rows_in"] += len(rows)
        done.append(year)

    if done:
        set_watermark(SOURCE, str(max(done)))
    stats["rows_out"] = stats["rows_in"]
    stats["message"] = f"years={done}"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
