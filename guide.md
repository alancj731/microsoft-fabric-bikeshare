# Bike-Share Demand & Weather Analytics on Microsoft Fabric — Step-by-Step Guide

An end-to-end Microsoft Fabric project: ingest public bike-share, weather and holiday data,
process it through a medallion lakehouse (bronze → silver → gold), stream live station status in
real time, and finish with a Direct Lake Power BI report — all deployed through Git and CI/CD.

**Story the report tells:** *How do weather, time of day and holidays drive bike-share demand and
station shortages — and which stations run empty right now?*

---

## Contents

- [0. Overview](#0-overview)
- [Phase 0 — Workspace & repo setup](#phase-0--workspace--repo-setup)
- [Phase 1 — Bronze: metadata-driven ingestion](#phase-1--bronze-metadata-driven-ingestion)
- [Phase 2 — Silver: cleaning & data quality](#phase-2--silver-cleaning--data-quality)
- [Phase 3 — Gold: star schema & SCD Type 2](#phase-3--gold-star-schema--scd-type-2)
- [Phase 4 — Real-time: Eventstream, Eventhouse, Activator](#phase-4--real-time-eventstream-eventhouse-activator)
- [Phase 5 — Semantic model & Power BI report](#phase-5--semantic-model--power-bi-report)
- [Phase 6 — Orchestration, logging & monitoring](#phase-6--orchestration-logging--monitoring)
- [Phase 7 — CI/CD & portfolio polish](#phase-7--cicd--portfolio-polish)
- [Appendix — Gotchas & cost control](#appendix--gotchas--cost-control)

---

## 0. Overview

### Data sources (free, no API keys)

| Source | URL | What it gives | Load style |
|---|---|---|---|
| Citi Bike trip history | `https://s3.amazonaws.com/tripdata/index.html` (file list) | Millions of trips/month: stations, start/end time, bike type, member type | Batch, monthly, incremental |
| Citi Bike GBFS (live) | `https://gbfs.citibikenyc.com/gbfs/gbfs.json` (auto-discovery) | Live station info + bikes/docks available, ~every 60 s | Streaming |
| Open-Meteo | `https://archive-api.open-meteo.com/v1/archive` | Hourly temperature, rain, snow, wind | Batch, incremental by date |
| Nager.Date | `https://date.nager.at/api/v3/PublicHolidays/{year}/US` | Public holidays | Batch, yearly |

> **About the Citi Bike link:** the trip files are simply public HTTPS downloads (they happen to be
> hosted by Citi Bike on Amazon). No AWS account or S3 bucket is involved — Fabric downloads the
> files over HTTPS and everything is stored in OneLake.

### Architecture

```
          ┌──────────── BATCH ────────────┐            ┌──────── REAL-TIME ────────┐
 Citi Bike files ─┐                                     GBFS station_status
 Open-Meteo ──────┼─► Data Pipeline (metadata-driven)     │ Python poller (60 s)
 Nager.Date ──────┘         │                             ▼
                            ▼                          Eventstream
                lh_bronze  (raw files + raw Delta)        │
                            │ Spark notebooks             ▼
                            ▼ DQ rules → quarantine    Eventhouse (KQL DB)
                lh_silver  (clean, typed, conformed)      ├─► Real-Time Dashboard
                            │ MERGE / SCD2                ├─► Activator alerts
                            ▼                             │
                lh_gold    (star schema) ◄────────────────┘ hourly rollup via OneLake shortcut
                            │
                            ▼
                Direct Lake semantic model ─► Power BI report (5 pages)

                All items in Git (GitHub) ─► Deployment: DEV ─► PROD
```

### What makes this project "not beginner"

- Metadata-driven, parameterized, **incremental & idempotent** ingestion with watermarks
- **Data-quality framework** with quarantine table and DQ metrics
- **SCD Type 2** station dimension using Delta `MERGE`
- Delta performance tuning (partitioning, `OPTIMIZE`, V-Order, Z-Order) with measured results
- **Real-time** path: Eventstream → Eventhouse → KQL anomaly detection → Activator alerts
- Lambda-style merge of batch and streaming data in gold
- Star schema with multiple fact grains and role-playing dimensions
- **Direct Lake** model, calculation groups, field parameters, RLS, what-if parameters
- Run-audit logging, ops-health report page
- Git integration, unit tests, CI/CD from DEV to PROD

### Naming conventions used in this guide

| Item | Name |
|---|---|
| Workspaces | `bikeshare-dev`, `bikeshare-prod` |
| Lakehouses | `lh_bronze`, `lh_silver`, `lh_gold` |
| Notebooks | `nb_00_common`, `nb_10_ingest_trips`, `nb_11_ingest_weather`, … |
| Pipelines | `pl_ingest_master`, `pl_daily_orchestrator` |
| Eventstream / Eventhouse | `es_station_status`, `eh_bikeshare` |
| Semantic model / report | `sm_bikeshare`, `rpt_bikeshare` |

---

## Phase 0 — Workspace & repo setup

**Goal:** a DEV workspace with three lakehouses, connected to Git, with the Phase 1 notebooks imported.
**Effort:** ~0.5 day

The repository is already scaffolded in this folder:

```
fabric-bikeshare/
├── notebooks/              # notebook source (percent-format .py) — Phase 1 is ready
├── scripts/
│   ├── build_notebooks.py  # notebooks/*.py → dist/notebooks/*.ipynb (for Fabric import)
│   └── run_local.py        # run a notebook on local Spark + Delta for testing
├── docs/
│   └── pl_ingest_master.md # click-by-click pipeline build
├── fabric/                 # Fabric Git integration syncs workspace items here
├── src/bikeshare/          # unit-testable transformation code (Phase 2)
├── tests/                  # pytest tests (Phase 2)
├── poller/                 # GBFS → Eventstream producer (Phase 4)
├── .github/workflows/      # CI/CD (Phase 7)
├── .gitignore              # ignores .env, dist/, local test data
└── README.md
```

### Steps

- [ ] **0.1** Create workspace `bikeshare-dev` and assign it to your Fabric capacity
      (Workspace settings → License info → Fabric capacity).
- [ ] **0.2** Create workspace `bikeshare-prod` the same way (used in Phase 7).
- [ ] **0.3** In `bikeshare-dev`, create three lakehouses: `lh_bronze`, `lh_silver`, `lh_gold`.
      > If the "Lakehouse schemas" option is on when you create them, set `USE_SCHEMAS = True`
      > in `nb_00_common` (tables become `lh_bronze.dbo.<table>`).
> **Branching:** day-to-day work happens on the **`dev`** branch, which the `bikeshare-dev`
> workspace syncs with. `main` is kept for production: it only changes through a pull request
> from `dev`, and in Phase 7 a merge to `main` deploys to `bikeshare-prod`.

- [ ] **0.4** Push the `dev` branch to the GitHub repository `microsoft-fabric-bikeshare`:

```bash
git add . && git commit -m "Scaffold project and Phase 1 bronze notebooks"
```

```bash
git remote add origin https://github.com/alancj731/microsoft-fabric-bikeshare.git
```

```bash
git push -u origin dev
```

- [ ] **0.5** Connect `bikeshare-dev` to GitHub: Workspace settings → **Git integration** →
      GitHub → fine-grained personal access token (Contents: read/write on this repo) →
      repo, branch **`dev`**, folder **`/fabric`**. Commit the workspace (the three lakehouses appear
      under `fabric/` on the `dev` branch in GitHub).
- [ ] **0.6** Create a Fabric **Environment** `env_bikeshare` (Runtime 1.3 or newer), publish it,
      and set it as the workspace default (Workspace settings → Data Engineering/Science → Spark
      settings → Environment). Phase 2 attaches the `bikeshare` wheel to it.
- [ ] **0.7** Build the importable notebooks:

```bash
python3 scripts/build_notebooks.py
```

- [ ] **0.8** In `bikeshare-dev`: **Import → Notebook → From this computer** → select all six files
      in `dist/notebooks/`. Open each one and:
      - **Add data items → Existing data source → `lh_bronze`**, and make it the default lakehouse.
      - Confirm the second cell shows the **Parameters** tag (if not: cell `…` menu →
        *Toggle parameter cell*).
- [ ] **0.9** Commit the workspace again from the Source control panel. From now on the
      `fabric/` folder is the source of truth for notebooks — edit in Fabric (or VS Code) and
      commit there; `notebooks/*.py` only served to bootstrap them.

**Done when:** the three lakehouses and six notebooks exist in `bikeshare-dev` and appear under
`fabric/` in GitHub.

---

## Phase 1 — Bronze: metadata-driven ingestion

**Goal:** a single parameterized pipeline that reads a config table and lands raw data for every
source, loading only what is new.
**Effort:** 1–2 days (the notebooks are written and tested; what remains is running them in
Fabric and building the pipeline)

### What the notebooks do

| Notebook | Source | Target table (`lh_bronze`) | Incremental by |
|---|---|---|---|
| `nb_00_common` | — shared helpers, included with `%run` | — | — |
| `nb_01_setup_config` | — | `ingestion_config`, `etl_run_log` | — |
| `nb_10_ingest_trips` | Citi Bike monthly zip (0.2–1 GB, 4 CSV parts) | `citibike_trips_raw` | month (`_source_month`) |
| `nb_11_ingest_weather` | Open-Meteo archive API | `weather_hourly_raw` | date range (`_batch_id`) |
| `nb_12_ingest_holidays` | Nager.Date API | `holidays_raw` | year (`_year`) |
| `nb_13_ingest_stations` | GBFS `station_information` (resolved from `gbfs.json`) | `station_information_raw` | daily snapshot (`snapshot_date`) |

Design points worth explaining in interviews / the README:

- **Metadata-driven:** each source is a row in `ingestion_config` (URL template, JSON `options`,
  `watermark`, `enabled`). The pipeline loops over enabled rows.
- **Idempotent:** every load replaces only its own partition (`replaceWhere`), so a re-run
  never duplicates rows. Tested: rewinding the trips watermark and re-running left
  3,860,371 rows for 2026-04, all `ride_id`s unique.
- **Resumable:** the trips watermark advances after *each* month, so a failure in month 3 keeps
  months 1–2.
- **Raw-first:** zip contents and API JSON are kept in `Files/raw/...` for replay; bronze
  tables keep source columns as strings plus lineage columns (`_source_file`, `_ingested_at`,
  `_pipeline_run_id`).
- **Audited:** every notebook run (success or failure) writes a row to `etl_run_log`.
- **Large-file safe:** trip zips are streamed to the driver's local disk, not held in memory.

### Steps

- [ ] **1.1** Run `nb_01_setup_config`. Adjust its parameters first if you want a different
      history start (defaults: trips from **2026-01**, weather from 2026-01-01, holidays from 2026).
      Re-running it keeps existing watermarks unless `reset_config = True`.
- [ ] **1.2** Run `nb_13_ingest_stations` → ~2,500 rows in `station_information_raw`.
- [ ] **1.3** Run `nb_12_ingest_holidays` and `nb_11_ingest_weather`.
- [ ] **1.4** Run `nb_10_ingest_trips` with `max_months = 1` first (≈1–2 min per month in Fabric),
      then without the override (loads `max_months_per_run` = 2 months per run).
- [ ] **1.5** Check results in the `lh_bronze` **SQL analytics endpoint**:

```sql
SELECT source, watermark, updated_at FROM ingestion_config;

SELECT notebook, status, rows_out, message, started_at
FROM etl_run_log ORDER BY started_at DESC;

SELECT _source_month, COUNT(*) AS trips FROM citibike_trips_raw GROUP BY _source_month;
```

- [ ] **1.6** Build the pipeline `pl_ingest_master` (Lookup → Filter → ForEach → Switch →
      Notebook) following **[docs/pl_ingest_master.md](docs/pl_ingest_master.md)**. Before the
      first run, make the four notebooks share **one** Spark session. Otherwise each Notebook
      activity starts its own session, and on a small capacity the pipeline fails with
      `TooManyRequestsForCapacity` (see the troubleshooting box below):
      1. Workspace settings → **Data Engineering/Science → Spark settings → High concurrency** →
         turn on **For pipeline running multiple notebooks** → Save.
      2. On each Notebook activity (`nb_trips`, `nb_weather`, `nb_holidays`, `nb_stations`):
         **Settings → Advanced settings → Session tag** = `ingest`. Use exactly the same text on all
         four, because a different tag starts a separate session.
      3. On each Notebook activity: **General → Retry** `2`, **Retry interval (sec)** `120`, so a
         short capacity peak is retried after it has passed.
- [ ] **1.7** Run the pipeline twice; the second run must not change existing row counts.
      With the shared session, only the first notebook spends time starting Spark; the next three
      start within seconds.
- [ ] **1.8** Schedule it daily (the station snapshot needs one run per day for SCD2 history).
- [ ] **1.9** Run the trips notebook / pipeline until the history you want is loaded
      (each run adds 2 months; Citi Bike publishes each month in the first weeks of the next).
- [ ] **1.10** Commit the workspace to Git.

> **Troubleshooting: `TooManyRequestsForCapacity` (HTTP 430).** A Notebook activity fails after
> about 20 s with *"Failed to create Livy session … you've hit spark overall capacity compute
> limit"*, and `etl_run_log` has no row for that notebook (it never started).
> The notebook itself is fine: the capacity had no free Spark cores to start another session.
> Every Notebook activity without a shared session tag starts its own session, a just-finished
> session can still hold its cores for a moment, and **interactive notebook sessions count too**.
> An interactive session stays alive until you stop it or it times out after about 20 minutes idle.
> On a trial or F2–F8 capacity, one or two sessions can use up everything.
>
> - **Fix now:** stop your open notebook sessions (notebook ribbon → **Stop session**, or the
>   Monitoring hub → cancel running notebooks), then re-run the pipeline. This is safe because
>   the loads are idempotent: sources that already succeeded are not duplicated.
> - **Prevent it:** use the shared session tag and retry settings from step 1.6. To see what is
>   holding capacity, check Workspace settings → **Job management**, which lists running and
>   queued Spark jobs.

> **Testing changes locally (optional):** `scripts/run_local.py` runs any notebook on a local
> Spark 3.5 + Delta 3.2 (≈ Fabric Runtime 1.3), with `.localtest/` acting as the lakehouse.
> Needs `uv` and JDK 17 — usage is in the script's docstring.

**Done when:** `pl_ingest_master` runs on a schedule, a second run loads nothing twice, and
`etl_run_log` shows a row per notebook run.

---

## Phase 2 — Silver: cleaning & data quality

**Goal:** typed, de-duplicated, validated tables; bad rows quarantined, not dropped silently.
**Effort:** 2–3 days

### 2.1 Unit-testable transforms (`src/bikeshare/transforms.py`)

```python
from pyspark.sql import DataFrame, functions as F

def haversine_km(lat1, lon1, lat2, lon2):
    r = 6371.0
    dlat = F.radians(lat2 - lat1)
    dlon = F.radians(lon2 - lon1)
    a = (F.sin(dlat / 2) ** 2
         + F.cos(F.radians(lat1)) * F.cos(F.radians(lat2)) * F.sin(dlon / 2) ** 2)
    return 2 * r * F.asin(F.sqrt(a))

def clean_trips(df: DataFrame) -> DataFrame:
    return (df
        .withColumn("started_at", F.to_timestamp("started_at"))
        .withColumn("ended_at", F.to_timestamp("ended_at"))
        .withColumn("start_lat", F.col("start_lat").cast("double"))
        .withColumn("start_lng", F.col("start_lng").cast("double"))
        .withColumn("end_lat", F.col("end_lat").cast("double"))
        .withColumn("end_lng", F.col("end_lng").cast("double"))
        .withColumn("duration_min",
                    (F.unix_timestamp("ended_at") - F.unix_timestamp("started_at")) / 60.0)
        .withColumn("distance_km",
                    haversine_km(F.col("start_lat"), F.col("start_lng"),
                                 F.col("end_lat"), F.col("end_lng")))
        .withColumn("trip_date", F.to_date("started_at"))
        .dropDuplicates(["ride_id"]))
```

### 2.2 DQ rules (`src/bikeshare/dq.py`)

```python
from pyspark.sql import DataFrame, functions as F

TRIP_RULES = {
    "ride_id_not_null":        "ride_id IS NOT NULL",
    "times_not_null":          "started_at IS NOT NULL AND ended_at IS NOT NULL",
    "positive_duration":       "duration_min > 0",
    "duration_under_24h":      "duration_min < 1440",
    "start_station_present":   "start_station_id IS NOT NULL",
    "coords_in_nyc_bbox":      "start_lat BETWEEN 40.4 AND 41.0 AND start_lng BETWEEN -74.3 AND -73.6",
}

def apply_rules(df: DataFrame, rules: dict):
    """Returns (valid_df, quarantine_df). Quarantine rows carry the list of failed rules."""
    checks = [F.when(~F.expr(expr), F.lit(name)) for name, expr in rules.items()]
    flagged = df.withColumn("_failed_rules", F.array_compact(F.array(*checks)))
    valid = flagged.filter(F.size("_failed_rules") == 0).drop("_failed_rules")
    bad = flagged.filter(F.size("_failed_rules") > 0)
    return valid, bad
```

> Note: a rule expression that evaluates to `NULL` (e.g. comparing a null column) counts as
> passing with `~F.expr(...)`. Wrap with `coalesce(expr, false)` if you want null → fail:
> `F.when(~F.coalesce(F.expr(expr), F.lit(False)), F.lit(name))`.

### 2.3 Package & attach

- [ ] Build a wheel from `src/` (`python -m build`), upload it to `env_bikeshare` →
      **Custom libraries**, publish the environment.
      *(Simpler fallback: copy the functions into `nb_00_common` and `%run` it.)*
- [ ] Write pytest tests in `tests/` using a local `SparkSession` — e.g. negative duration goes
      to quarantine, duplicate `ride_id` removed, haversine of a known pair ≈ expected km.

### 2.4 Notebook `nb_20_silver_trips`

```python
%run nb_00_common
```

```python
from bikeshare.transforms import clean_trips
from bikeshare.dq import apply_rules, TRIP_RULES
from delta.tables import DeltaTable

started = dt.datetime.utcnow()
# Incremental: only months not yet in silver
done = [r[0] for r in spark.sql(
    "SELECT DISTINCT _source_month FROM lh_silver.trips").collect()] \
    if spark.catalog.tableExists("lh_silver.trips") else []
src = spark.table("lh_bronze.citibike_trips_raw").filter(~F.col("_source_month").isin(done))

valid, bad = apply_rules(clean_trips(src), TRIP_RULES)

(valid.write.mode("append").partitionBy("_source_month")
      .saveAsTable("lh_silver.trips"))
(bad.withColumn("_quarantined_at", F.current_timestamp())
    .write.mode("append").saveAsTable("lh_silver.trips_quarantine"))

# DQ metrics per rule
(bad.select("_source_month", F.explode("_failed_rules").alias("rule"))
    .groupBy("_source_month", "rule").count()
    .withColumn("measured_at", F.current_timestamp())
    .write.mode("append").saveAsTable("lh_silver.dq_metrics"))

log_run(pipeline_run_id, "nb_20_silver_trips", "citibike_trips", "Succeeded",
        rows_in=src.count(), rows_out=valid.count(), rows_quarantined=bad.count(),
        started_at=started)
```

### 2.5 Other silver notebooks

- [ ] `nb_21_silver_weather` — cast types, convert `time` to timestamp, de-duplicate on `time`
      with `MERGE` into `lh_silver.weather_hourly`, add `weather_hour_key = yyyyMMddHH`,
      derive `precip_category` (dry / light / moderate / heavy) and `temp_band`.
- [ ] `nb_22_silver_holidays` — de-duplicate on `date`, keep `localName`, `name`, `global`, `types`.
- [ ] `nb_23_silver_stations` — type the daily snapshots from `lh_bronze.station_information_raw`
      (`station_id`, `short_name`, `name`, `lat`, `lon`, `capacity`, `region_id`) into
      `lh_silver.station_snapshot`, one row per station per `snapshot_date`.

> **Station ID gotcha:** the trip files' `start_station_id` (e.g. `5329.03`) generally matches
> GBFS **`short_name`**, not GBFS `station_id` (a UUID). Verify on a sample before building joins.

**Done when:** silver row count + quarantine row count = bronze row count for each month, and
`dq_metrics` shows counts per rule.

---

## Phase 3 — Gold: star schema & SCD Type 2

**Goal:** a reporting-ready star schema in `lh_gold`.
**Effort:** 2–3 days

### 3.1 Model

```
                      dim_date (start)      dim_date (end)
                            │                     │
 dim_time ── fact_trip ─────┴─────────────────────┘
                 │   │
   dim_station (start)  dim_station (end)      dim_weather_hour
                 │                                   │
                 └───────── fact_trip ───────────────┘

 fact_station_status_hourly ── dim_date, dim_time, dim_station
```

| Table | Grain | Key columns |
|---|---|---|
| `fact_trip` | one trip | `ride_id`, `start_date_key`, `end_date_key`, `start_time_key`, `start_station_sk`, `end_station_sk`, `weather_hour_key`, `rideable_type`, `member_type`, `duration_min`, `distance_km` |
| `fact_station_status_hourly` | station × hour | `date_key`, `time_key`, `station_sk`, `avg_bikes`, `min_bikes`, `avg_docks`, `minutes_empty`, `minutes_full` |
| `dim_date` | day | `date_key` (yyyyMMdd), date, year, quarter, month, week, weekday, `is_weekend`, `is_holiday`, `holiday_name` |
| `dim_time` | hour | `time_key` (0–23), hour label, `day_part` (night/AM peak/midday/PM peak/evening) |
| `dim_station` | station version (SCD2) | `station_sk`, `station_id`, `short_name`, name, lat, lon, capacity, borough, `valid_from`, `valid_to`, `is_current` |
| `dim_weather_hour` | hour | `weather_hour_key`, temp, apparent temp, precip, `precip_category`, `temp_band`, wind |

### 3.2 `dim_date` and `dim_time`

- [ ] Notebook `nb_30_gold_dims`: generate dates with `F.sequence(start, end, interval 1 day)`
      covering trip history + 1 year ahead; left-join silver holidays for `is_holiday`.

### 3.3 SCD Type 2 `dim_station` — notebook `nb_31_gold_dim_station`

Source: `notebooks/nb_31_gold_dim_station.py`. It replays the snapshots in
`lh_silver.station_snapshot` **one date at a time, in order** (a missed day loses no change),
with one Delta `MERGE` per snapshot date `d`:

| Case | Action |
|---|---|
| new station | insert a version, `valid_from = d` |
| tracked attribute changed | close the current version (`valid_to = d`) and insert a new one from `d` |
| unchanged | only `last_seen_date = d` |
| station gone from the feed | close the current version (`valid_to = d`) |

The core of the merge — a changed station needs two actions (close + insert), so it is staged
twice: keyed on `station_id` (matches → close) and with a NULL key (never matches → insert):

```python
changed = (src.alias("s").join(current.alias("t"), "station_id")
              .filter("s.attr_hash <> t.attr_hash").select("s.*"))
staged = (src.withColumn("merge_key", F.col("station_id"))
             .unionByName(changed.withColumn("merge_key", F.lit(None).cast("string"))))

(tgt.alias("t")
    .merge(staged.alias("s"), "t.station_id = s.merge_key AND t.is_current AND t.station_sk <> -1")
    .whenMatchedUpdate(condition="t.attr_hash <> s.attr_hash",           # changed → close
                       set={"is_current": "false", "valid_to": "s.snapshot_date"})
    .whenMatchedUpdate(set={"last_seen_date": "s.snapshot_date"})        # unchanged
    .whenNotMatchedInsert(values=insert_values)                         # new / new version
    .whenNotMatchedBySourceUpdate(condition="t.is_current AND t.station_sk <> -1",
                                  set={"is_current": "false",           # gone from feed
                                       "valid_to": f"date'{d}'"})
    .execute())
```

Design choices:

- **Tracked attributes:** `short_name`, `name`, `lat`, `lon`, `capacity`, `region_id`, compared via
  `attr_hash`; `lat`/`lon` are rounded to 5 decimals (~1 m) so GPS jitter does not create versions.
- **Validity in dates, half-open:** `valid_from <= date < valid_to`; the current version has
  `valid_to = 9999-12-31`. The very first load starts at `1900-01-01`, so trips older than the
  first snapshot still find a station.
- **`station_sk`** = `xxhash64(station_id, valid_from)`: a stable integer (Power BI prefers integer
  keys), identical on every rebuild.
- **Unknown member** `station_sk = -1` for trips whose station is not in GBFS.
- **Invariants checked every run** (fails if broken): one current version per station, unique
  `station_sk`, `valid_from < valid_to`.
- `full_reload = True` rebuilds the history from all snapshots.

- [ ] Test it: manually change one station's capacity in a snapshot, re-run, confirm two rows
      for that station with correct `valid_from`/`valid_to`.

### 3.4 `fact_trip` — notebook `nb_32_gold_fact_trip`

Source: `notebooks/nb_32_gold_fact_trip.py`.

- Point-in-time station lookup: join `lh_silver.trips` to `dim_station` on
  `short_name = start_station_id` **and** `valid_from <= trip_date < valid_to` (half-open, so a
  trip on the day of a change matches exactly one version); same for the end station;
  `coalesce(..., -1)` for unknown. `dim_station` is broadcast, so trips are not shuffled.
- `start_date_key` / `end_date_key` = `yyyyMMdd`, `start_time_key` / `end_time_key` = hour,
  `weather_hour_key = date_format(date_trunc('hour', started_at), 'yyyyMMddHH')`.
- Written by month with `replaceWhere` on the `trip_month` partition (= the silver
  `_source_month`); parameters `reprocess_months` and `full_reload` (use after rebuilding
  `dim_station`).
- Fails if a month's fact row count differs from silver (a `short_name` shared by several
  stations would multiply trips), and prints NULL foreign-key counts and the share of trips with
  an unknown station.

### 3.5 Performance tuning (record before/after!)

```sql
-- Run in a notebook %%sql cell
OPTIMIZE lh_gold.fact_trip ZORDER BY (start_station_sk, start_date_key);
VACUUM lh_gold.fact_trip RETAIN 168 HOURS;
```

- [ ] Ensure V-Order is on for gold writes (`spark.conf.set("spark.sql.parquet.vorder.default", "true")`
      — check the current config name in Fabric docs for your runtime).
- [ ] Time a typical report query (e.g. trips by station by month) on the SQL analytics endpoint
      before and after `OPTIMIZE`; put the numbers in the README.

**Done when:** `fact_trip` row count = silver valid row count, no NULL foreign keys, SCD2 test passes.

---

## Phase 4 — Real-time: Eventstream, Eventhouse, Activator

**Goal:** live station availability streaming into KQL, with a live dashboard and alerts.
**Effort:** 2–3 days

### 4.1 Eventhouse & Eventstream

- [ ] Create Eventhouse `eh_bikeshare` (creates a KQL database of the same name).
- [ ] Create Eventstream `es_station_status`:
      - Source: **Custom endpoint** → copy the *Event Hub* connection string (keep it secret).
      - Destination: Eventhouse `eh_bikeshare`, new table `StationStatus`, JSON format.

### 4.2 Local poller (`poller/poller.py`)

```python
import json, os, time, requests
from azure.eventhub import EventHubProducerClient, EventData
from dotenv import load_dotenv

load_dotenv()
CONN = os.environ["EVENTSTREAM_CONN_STR"]
FEED = os.environ.get("GBFS_STATUS_URL")   # take station_status URL from gbfs.json

producer = EventHubProducerClient.from_connection_string(CONN)

def send(records):
    batch = producer.create_batch()
    for r in records:
        ev = EventData(json.dumps(r))
        try:
            batch.add(ev)
        except ValueError:                 # batch full → send and start a new one
            producer.send_batch(batch)
            batch = producer.create_batch()
            batch.add(ev)
    producer.send_batch(batch)

while True:
    data = requests.get(FEED, timeout=30).json()
    feed_ts = data["last_updated"]
    stations = data["data"]["stations"]
    send([{**s, "feed_last_updated": feed_ts} for s in stations])
    print(f"sent {len(stations)} station records @ {feed_ts}")
    time.sleep(max(60, data.get("ttl", 60)))
```

`poller/requirements.txt`: `azure-eventhub`, `requests`, `python-dotenv`.
Put `EVENTSTREAM_CONN_STR=...` in `poller/.env` — **never commit it** (`.env` is in `.gitignore`).

> Nested fields (e.g. `vehicle_types_available`) — either flatten in the poller or keep as
> `dynamic` in KQL and `mv-expand` when needed.

### 4.3 KQL queries (KQL Queryset `kql_station_status`)

```kusto
// Stations empty right now
StationStatus
| summarize arg_max(last_reported, *) by station_id
| where num_bikes_available == 0 and is_renting == 1
| project station_id, num_docks_available, reported = unixtime_seconds_todatetime(last_reported)
```

```kusto
// Availability anomalies per station, last 7 days, 15-minute buckets
StationStatus
| extend ts = unixtime_seconds_todatetime(last_reported)
| where ts > ago(7d)
| make-series avg_bikes = avg(num_bikes_available) default = 0
    on ts from ago(7d) to now() step 15m by station_id
| extend anomalies = series_decompose_anomalies(avg_bikes, 1.5)
| mv-expand ts to typeof(datetime), avg_bikes to typeof(double), anomalies to typeof(int)
| where anomalies != 0
```

- [ ] Create a **materialized view** for hourly rollups:

```kusto
.create materialized-view StationStatusHourly on table StationStatus
{
    StationStatus
    | extend ts = unixtime_seconds_todatetime(last_reported)
    | summarize avg_bikes = avg(num_bikes_available),
                min_bikes = min(num_bikes_available),
                avg_docks = avg(num_docks_available),
                samples_empty = countif(num_bikes_available == 0),
                samples = count()
      by station_id, hour = bin(ts, 1h)
}
```

### 4.4 Dashboard & alerts

- [ ] **Real-Time Dashboard** `rtd_station_ops`: tiles for empty stations (map, lat/lon from a
      station lookup), bikes available over time, top 10 stations by minutes empty today.
- [ ] **Activator**: from the Eventstream or dashboard tile, alert when a station in your
      "watch list" has `num_bikes_available == 0` for > 15 minutes → email/Teams.

### 4.5 Bring real-time data into gold (lambda merge)

- [ ] Turn on **OneLake availability** for the `StationStatusHourly` view/table in the KQL DB.
- [ ] In `lh_gold`, create a **shortcut** to it.
- [ ] Notebook `nb_33_gold_fact_station_status` builds `fact_station_status_hourly` from the
      shortcut, mapping `station_id` → current `station_sk` and computing `minutes_empty`
      (`samples_empty / samples * 60`).

> **Capacity tip:** run the poller only for demo windows (a few days to a couple of weeks), not
> 24/7.

**Done when:** the dashboard updates live while the poller runs, an Activator alert fires on a
test condition, and `fact_station_status_hourly` has rows.

---

## Phase 5 — Semantic model & Power BI report

**Goal:** a Direct Lake semantic model with advanced DAX and a polished 5-page report.
**Effort:** 3–4 days

### 5.1 Semantic model `sm_bikeshare`

- [ ] From `lh_gold` → **New semantic model** (Direct Lake). Add all fact and dim tables.
- [ ] Relationships:
      - `fact_trip[start_date_key]` → `dim_date[date_key]` (active)
      - `fact_trip[end_date_key]` → `dim_date[date_key]` (**inactive**, role-playing; use
        `USERELATIONSHIP` in measures)
      - `fact_trip[start_station_sk]` → `dim_station[station_sk]` (active), end station inactive
      - `fact_trip[start_time_key]` → `dim_time`, `fact_trip[weather_hour_key]` → `dim_weather_hour`
      - `fact_station_status_hourly` → `dim_date`, `dim_time`, `dim_station`
- [ ] Mark `dim_date` as a **date table**. Hide all key columns. Set sort-by columns
      (month name by month number, day_part by its order).
- [ ] Create display folders: *Trips*, *Stations*, *Weather*, *Ops*.

### 5.2 Measures

```dax
Trips = COUNTROWS ( fact_trip )

Avg Duration (min) = AVERAGE ( fact_trip[duration_min] )

Total Distance (km) = SUM ( fact_trip[distance_km] )

Member Share % =
DIVIDE (
    CALCULATE ( [Trips], fact_trip[member_type] = "member" ),
    [Trips]
)

Trips Ending (by end date) =
CALCULATE ( [Trips], USERELATIONSHIP ( fact_trip[end_date_key], dim_date[date_key] ) )

Rain Impact % =
VAR Wet = CALCULATE ( [Trips], dim_weather_hour[precip_category] <> "dry" )
VAR Dry = CALCULATE ( [Trips], dim_weather_hour[precip_category] = "dry" )
VAR WetHours = CALCULATE ( DISTINCTCOUNT ( fact_trip[weather_hour_key] ), dim_weather_hour[precip_category] <> "dry" )
VAR DryHours = CALCULATE ( DISTINCTCOUNT ( fact_trip[weather_hour_key] ), dim_weather_hour[precip_category] = "dry" )
RETURN DIVIDE ( DIVIDE ( Wet, WetHours ), DIVIDE ( Dry, DryHours ) ) - 1

Station Empty Minutes = SUM ( fact_station_status_hourly[minutes_empty] )

Net Flow =   // trips arriving minus departing, for rebalancing insight
VAR Departures = [Trips]
VAR Arrivals =
    CALCULATE (
        [Trips],
        USERELATIONSHIP ( fact_trip[end_station_sk], dim_station[station_sk] )
    )
RETURN Arrivals - Departures
```

### 5.3 Calculation group `Time Intelligence`

Create in Power BI Desktop (Model view → Calculation group) or Tabular Editor:

| Item | Expression |
|---|---|
| Current | `SELECTEDMEASURE()` |
| YTD | `CALCULATE ( SELECTEDMEASURE(), DATESYTD ( dim_date[date] ) )` |
| PY | `CALCULATE ( SELECTEDMEASURE(), SAMEPERIODLASTYEAR ( dim_date[date] ) )` |
| YoY % | `VAR PY = CALCULATE ( SELECTEDMEASURE(), SAMEPERIODLASTYEAR ( dim_date[date] ) ) RETURN DIVIDE ( SELECTEDMEASURE() - PY, PY )` |
| Rolling 7D | `CALCULATE ( SELECTEDMEASURE(), DATESINPERIOD ( dim_date[date], MAX ( dim_date[date] ), -7, DAY ) )` |

Set a **format string expression** on *YoY %* so it shows as a percentage.

### 5.4 Other advanced features

- [ ] **Field parameter** "Breakdown by": rideable type / member type / day part / precip category.
- [ ] **What-if parameter** "Rain (mm)" + measure estimating demand change using a simple
      regression slope computed in a gold table (or with `LINESTX` in DAX).
- [ ] **Row-level security** role `Borough` filtering `dim_station[borough]` by a mapping table
      (`USERPRINCIPALNAME()`), test with *View as role*.
- [ ] **Dynamic titles** using `SELECTEDVALUE` of the field parameter.

### 5.5 Report pages (`rpt_bikeshare`)

1. **Executive overview** — KPI cards (Trips, YoY %, Avg duration, Member share), trend line
   with the calculation group, member vs casual split.
2. **Weather impact** — trips by temp band and precip category, scatter of hourly trips vs
   temperature, Rain Impact % card, what-if slicer.
3. **Stations & flows** — map of stations sized by trips, coloured by Net Flow; top stations
   table; drill-through to a station detail page.
4. **Live operations** — empty minutes by station/hour heatmap (`fact_station_status_hourly`),
   link to the Real-Time Dashboard.
5. **Data & pipeline health** — from `etl_run_log` and `dq_metrics`: runs per day, failures,
   rows quarantined by rule, freshness ("last loaded month").

Add: consistent theme JSON, bookmarks for "Members / Casual" toggle, tooltips pages, and
mobile layout for page 1.

**Done when:** all pages work with slicers, RLS test passes, and report visuals load in Direct
Lake mode (check that queries don't fall back to DirectQuery — use Performance analyzer).

---

## Phase 6 — Orchestration, logging & monitoring

**Goal:** everything runs on a schedule, failures are visible and alert you.
**Effort:** 1–2 days

- [ ] Pipeline `pl_daily_orchestrator`:
      1. Invoke `pl_ingest_master`
      2. Silver notebooks (trips, weather, holidays, stations) — parallel where independent
      3. Gold notebooks (dims → dim_station SCD2 → facts)
      4. `OPTIMIZE` notebook (weekly — use an If Condition on `dayOfWeek(utcNow())`)
      5. Semantic model **refresh** activity (refreshes Direct Lake framing)
- [ ] On failure paths → Teams/Outlook activity with `@pipeline().RunId` and the error message,
      plus a `log_run(..., status="Failed")` call.
- [ ] Schedule `pl_daily_orchestrator` daily (e.g. 06:00).
- [ ] Add a **freshness check** notebook: fail the pipeline if the newest trip month is more than
      2 months old or if quarantine rate > 2 % for a month.
- [ ] Review the **Monitoring hub** and the **Capacity Metrics app** once; screenshot both for
      the README.

**Done when:** a deliberately broken notebook triggers an alert and shows as Failed in
`etl_run_log` and on report page 5.

---

## Phase 7 — CI/CD & portfolio polish

**Goal:** DEV → PROD promotion from Git, tests in CI, and a README that sells the project.
**Effort:** 1–2 days

### 7.1 CI — unit tests

`.github/workflows/ci.yml`:

```yaml
name: ci
on: [pull_request, push]
jobs:
  test:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-python@v5
        with: { python-version: "3.11" }
      - uses: actions/setup-java@v4
        with: { distribution: temurin, java-version: "17" }
      - run: pip install pyspark delta-spark pytest
      - run: pytest -q tests
```

### 7.2 CD — choose one

**Option A: Fabric deployment pipelines (UI)**
- [ ] Create deployment pipeline `dp_bikeshare` with stages *Development* (`bikeshare-dev`) and
      *Production* (`bikeshare-prod`).
- [ ] Add **deployment rules**: notebooks' default lakehouse → PROD lakehouses; semantic model
      data source → PROD `lh_gold`.
- [ ] Deploy, then run `nb_01_setup_config` and `pl_daily_orchestrator` in PROD.

**Option B: `fabric-cicd` from GitHub Actions (more impressive)**
- [ ] Create a service principal (app registration) and give it Contributor on `bikeshare-prod`;
      enable "Service principals can use Fabric APIs" in the tenant settings.
- [ ] Add a `parameter.yml` that swaps DEV lakehouse/workspace IDs for PROD ones.
- [ ] Workflow `cd.yml` on push to `main`. Work stays on `dev` (synced with `bikeshare-dev`).
      To release, open a pull request `dev` → `main`; CI runs on the PR, and merging it deploys to PROD:

```python
# deploy.py — run by the workflow
from fabric_cicd import FabricWorkspace, publish_all_items
from azure.identity import ClientSecretCredential
import os

cred = ClientSecretCredential(os.environ["AZURE_TENANT_ID"],
                              os.environ["AZURE_CLIENT_ID"],
                              os.environ["AZURE_CLIENT_SECRET"])
ws = FabricWorkspace(
    workspace_id=os.environ["PROD_WORKSPACE_ID"],
    repository_directory="fabric",
    environment="PROD",
    item_type_in_scope=["Notebook", "DataPipeline", "Environment", "SemanticModel", "Report"],
    token_credential=cred,
)
publish_all_items(ws)
```

Store secrets in GitHub **Actions secrets**, never in the repo.

### 7.3 Portfolio polish

- [ ] `README.md`: problem statement, architecture diagram (`docs/architecture.png`), tech
      used per layer, data model diagram, **design decisions** (why SCD2, why Direct Lake,
      why lambda), performance numbers from 3.5, screenshots of each report page and the
      Real-Time Dashboard, "how to run" section.
- [ ] Record a 3–5 minute demo video walking from pipeline run → report.
- [ ] Add a "Lessons learned / what I'd do next" section (e.g. ML demand forecast with Fabric
      Data Science + MLflow, semantic-link (`sempy`) model tests, Purview lineage).

**Done when:** a pull request from `dev` runs the tests, merging it into `main` deploys to PROD,
and the README stands on its own.

---

## Appendix — Gotchas & cost control

| Topic | Note |
|---|---|
| Capacity usage | Pause or scale down your capacity when not working; the streaming poller + Eventhouse consume capacity continuously — run them only for demo windows. |
| Spark capacity limit | `TooManyRequestsForCapacity` (HTTP 430) when a notebook starts means there are too many Spark sessions for the SKU. Stop idle interactive sessions, and let the pipeline notebooks share one session (high concurrency + session tag `ingest`, step 1.6). |
| Data volume | Start with 3–6 months of trips; one full year is tens of millions of rows. |
| Citi Bike file names | From 2024 on: one `YYYYMM-citibike-tripdata.zip` per month, containing `-part1..4.csv`. 2019–2023 are yearly bundles (`YYYY-citibike-tripdata.zip`) — not handled by `nb_10_ingest_trips`. |
| Trip schema change | Files before Feb 2021 use a different schema (`tripduration`, `starttime`, `bikeid`…). Stick to 2021+ or add a schema-mapping step in silver. |
| Station IDs | Trip `start_station_id` ↔ GBFS `short_name`, not GBFS `station_id`. |
| Weather archive lag | Open-Meteo archive data trails real time by several days; the forecast API covers recent days if needed. |
| Time zones | Trips are in local NYC time; request Open-Meteo with `timezone=America/New_York` so hourly keys line up. Watch DST hours. |
| Direct Lake fallback | Some features (e.g. SQL-endpoint security, too-large tables for the capacity SKU) cause DirectQuery fallback; check with Performance analyzer. |
| Secrets | Eventstream connection string and service principal secrets go in `.env` / GitHub secrets only. |
| Sharing | Viewing your own report is free; sharing with others needs Power BI Pro (or F64+). For a portfolio, screenshots + video + repo are usually enough. |

---

### Progress tracker

| Phase | Status |
|---|---|
| 0 — Setup | ☐ |
| 1 — Bronze ingestion | ☐ |
| 2 — Silver & DQ | ☐ |
| 3 — Gold & SCD2 | ☐ |
| 4 — Real-time | ☐ |
| 5 — Semantic model & report | ☐ |
| 6 — Orchestration & ops | ☐ |
| 7 — CI/CD & polish | ☐ |
