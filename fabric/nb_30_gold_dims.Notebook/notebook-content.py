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

# # nb_30_gold_dims — `dim_date` and `dim_time` → `lh_gold`
# 
# **dim_date** — one row per day, generated with `F.sequence(start, end, interval 1 day)`:
# 
# * from 1 Jan of the first year with trip data (`lh_silver.trips`)
# * to 31 Dec of next year (trip history + at least 1 year ahead)
# * left-joined to `lh_silver.holidays` (only holidays that apply to New York) for
#   `is_holiday` / `holiday_name`.
# 
# Whole years, no gaps: Power BI needs that to mark it as a date table.
# 
# **dim_time** — 24 rows, one per hour, with `day_part` (night / AM peak / midday / PM peak / evening).
# 
# Both are small and rebuilt in full every run. Default lakehouse: `lh_bronze`.

# PARAMETERS CELL ********************

pipeline_run_id = "manual"
years_ahead = 1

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

TRIPS = tbl("trips", lakehouse="lh_silver")
HOLIDAYS = tbl("holidays", lakehouse="lh_silver")
DIM_DATE = tbl("dim_date", lakehouse="lh_gold")
DIM_TIME = tbl("dim_time", lakehouse="lh_gold")

today = dt.date.today()
first_trip, last_trip = (spark.table(TRIPS).agg(F.min("trip_date"), F.max("trip_date")).first()
                         if spark.catalog.tableExists(TRIPS) else (None, None))
if first_trip is None:
    print(f"{TRIPS} is empty or missing — starting the calendar at this year")
start = dt.date((first_trip or today).year, 1, 1)
end = dt.date(max(today, last_trip or today).year + int(years_ahead), 12, 31)
print(f"dim_date: {start} .. {end}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## dim_date

# CELL ********************

def build_dim_date(start, end):
    d = F.col("date")
    days = spark.range(1).select(
        F.explode(F.sequence(F.lit(start), F.lit(end), F.expr("interval 1 day"))).alias("date"))
    iso_dow = (F.dayofweek(d) + 5) % 7 + 1          # Spark: 1 = Sunday → ISO: 1 = Monday … 7 = Sunday
    return days.select(
        F.date_format(d, "yyyyMMdd").cast("int").alias("date_key"),
        d,
        F.year(d).alias("year"),
        F.quarter(d).alias("quarter"),
        F.concat(F.lit("Q"), F.quarter(d)).alias("quarter_label"),
        F.month(d).alias("month"),
        F.date_format(d, "MMMM").alias("month_name"),
        F.date_format(d, "MMM").alias("month_short"),
        F.date_format(d, "yyyyMM").cast("int").alias("year_month_key"),   # sort key for year_month
        F.date_format(d, "yyyy-MM").alias("year_month"),
        F.weekofyear(d).alias("iso_week"),
        F.dayofmonth(d).alias("day_of_month"),
        F.dayofyear(d).alias("day_of_year"),
        iso_dow.alias("day_of_week"),
        F.date_format(d, "EEEE").alias("day_name"),
        F.date_format(d, "EEE").alias("day_short"),
        (iso_dow >= 6).alias("is_weekend"),
        F.date_trunc("week", d).cast("date").alias("week_start"),          # Monday
        F.trunc(d, "month").alias("month_start"),
    )

def ny_holidays():
    """One row per date with the holiday name — only holidays observed in New York."""
    if not spark.catalog.tableExists(HOLIDAYS):
        print(f"{HOLIDAYS} missing — is_holiday will be false everywhere (run nb_22_silver_holidays)")
        return spark.createDataFrame([], "date date, holiday_name string")
    return (spark.table(HOLIDAYS).filter("applies_to_ny")
                 .select("date", F.col("name").alias("holiday_name")))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

with audited(pipeline_run_id, "nb_30_gold_dims", "dim_date") as stats:
    dim_date = (build_dim_date(start, end)
                .join(ny_holidays(), "date", "left")
                .withColumn("is_holiday", F.col("holiday_name").isNotNull())
                .withColumn("is_workday", ~F.col("is_weekend") & ~F.col("is_holiday"))
                .orderBy("date"))
    (dim_date.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
             .saveAsTable(DIM_DATE))
    stats["rows_out"] = spark.table(DIM_DATE).count()
    expected = (end - start).days + 1
    if stats["rows_out"] != expected:
        raise RuntimeError(f"dim_date has {stats['rows_out']} rows, expected {expected}")
    stats["message"] = f"{start}..{end}, holidays={spark.table(DIM_DATE).filter('is_holiday').count()}"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## dim_time

# CELL ********************

DAY_PARTS = [  # (first hour, last hour, name) — sort order = list order
    (0, 5, "Night"),
    (6, 9, "AM peak"),
    (10, 15, "Midday"),
    (16, 19, "PM peak"),
    (20, 23, "Evening"),
]

def day_part(hour):
    for i, (lo, hi, name) in enumerate(DAY_PARTS, start=1):
        if lo <= hour <= hi:
            return name, i

rows = []
for h in range(24):
    name, sort = day_part(h)
    rows.append((h, f"{h:02d}:00", f"{h % 12 or 12} {'AM' if h < 12 else 'PM'}", name, sort,
                 h in range(6, 10) or h in range(16, 20)))

with audited(pipeline_run_id, "nb_30_gold_dims", "dim_time") as stats:
    dim_time = spark.createDataFrame(
        rows, "time_key int, hour_label string, hour_12_label string, day_part string, "
              "day_part_sort int, is_peak boolean")
    (dim_time.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
             .saveAsTable(DIM_TIME))
    stats["rows_out"] = spark.table(DIM_TIME).count()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(spark.table(DIM_DATE).filter("is_holiday").select("date", "day_name", "holiday_name"))
display(spark.table(DIM_TIME).orderBy("time_key"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
