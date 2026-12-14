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

> **Adding notebooks:** new notebooks are written in `notebooks/*.py`, built with
> `python3 scripts/build_notebooks.py`, imported (**Import → Notebook → From this computer**,
> `dist/notebooks/*.ipynb`), given `lh_bronze` as default lakehouse and committed from Source
> control. From then on the `fabric/` copy is the source of truth. `%run` must be alone in its cell.

Source: `notebooks/nb_20_silver_trips.py`. Needs the `bikeshare` wheel (`env_bikeshare`).

- Picks the `_source_month`s in bronze that are in neither `trips` nor `trips_quarantine`
  (plus `reprocess_months`, e.g. `"2026-03,2026-04"`).
- Per month: `clean_trips` (types, `duration_min`, `distance_km`, `trip_date`, de-duplicate
  `ride_id`) → `apply_rules(TRIP_RULES)` → valid rows to `lh_silver.trips`, failed rows with
  `_failed_rules` + `_quarantined_at` to `lh_silver.trips_quarantine`, per-rule counts to
  `lh_silver.dq_metrics`.
- All three tables are partitioned by `_source_month` and each month is **replaced**
  (`write_partition` / `replaceWhere`), so re-runs never duplicate.
- Counts come from the written tables (no recomputation); the run is logged with `audited(...)`
  (rows in / out / quarantined, duplicates dropped in the message).

Local run (optional): `PYTHONPATH=src` plus the `uv` command from `scripts/run_local.py`.

### 2.5 Other silver notebooks

- [ ] `nb_21_silver_weather` → `lh_silver.weather_hourly`: only bronze rows ingested since the
      last run; renames/types the columns (`temp_c`, `precip_mm`, …; pandas `NaN` → `NULL`),
      `weather_time` (NYC local), `weather_hour_key = yyyyMMddHH`, `precip_category`
      (dry / light < 2.5 mm / moderate < 7.6 mm / heavy) and `temp_band`; de-duplicated on the
      hour (latest ingest wins) and **MERGEd** on `weather_hour_key`. The DST fall-back hour
      appears twice in the source and is kept once.
- [ ] `nb_22_silver_holidays` → `lh_silver.holidays`: typed (`is_global`, `types` / `counties`
      arrays), `applies_to_ny` (national or listed for `US-NY` — Nager.Date also returns other
      states' holidays), one row per date (other names on that date in `other_names`); rebuilt
      in full.
- [ ] `nb_23_silver_stations` → `lh_silver.station_snapshot`: typed daily snapshots (`station_id`,
      `short_name`, `name`, `lat`, `lon`, `capacity`, `region_id`, …), one row per station per
      `snapshot_date`; processes the latest snapshot in silver again plus newer ones.

> **Station ID gotcha:** the trip files' `start_station_id` (e.g. `5329.03`) generally matches
> GBFS **`short_name`**, not GBFS `station_id` (a UUID). Verify on a sample before building joins.

To see whether a silver notebook has anything to do, compare the newest bronze vs. silver
`_ingested_at` (weather, holidays) or `snapshot_date` (stations); all three print
"up to date" when there is nothing new.

**Done when:** per month, silver + quarantine = bronze − duplicates dropped (logged in
`etl_run_log.message`), and `dq_metrics` shows counts per rule.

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
| `fact_station_status_hourly` | station × hour (UTC hour; NYC-local keys) | `date_key`, `time_key`, `station_sk`, `station_id`, `hour_utc`, `avg_bikes`, `min_bikes`, `avg_docks`, `samples`, `observed_min`, `minutes_empty`, `minutes_full` |
| `dim_date` | day | `date_key` (yyyyMMdd), date, year, quarter, month, week, weekday, `is_weekend`, `is_holiday`, `holiday_name` |
| `dim_time` | hour | `time_key` (0–23), hour label, `day_part` (night/AM peak/midday/PM peak/evening) |
| `dim_station` | station version (SCD2) | `station_sk`, `station_id`, `short_name`, name, lat, lon, capacity, `region_id`, `valid_from`, `valid_to`, `is_current` |
| `dim_weather_hour` | hour | `weather_hour_key`, temp, apparent temp, precip, `precip_category`, `temp_band`, wind (built in Phase 5, `nb_34`) |

### 3.2 `dim_date` and `dim_time` — notebook `nb_30_gold_dims`

Source: `notebooks/nb_30_gold_dims.py`. Both tables are small and rebuilt in full each run.

- `dim_date`: `F.sequence(start, end, interval 1 day)` from **1 Jan of the first trip year** to
  **31 Dec of next year** (`years_ahead` parameter) — whole years without gaps, as Power BI's
  *Mark as date table* requires; the run fails if a day is missing. Columns: `date_key`
  (yyyyMMdd), date, year, quarter, month / month name, `year_month(_key)`, ISO week,
  `day_of_week` (1 = Monday), day name, `is_weekend`, `week_start`, `month_start`,
  `holiday_name`, `is_holiday`, `is_workday`. Holidays are left-joined from `lh_silver.holidays`
  **where `applies_to_ny`** (national or New York).
- `dim_time`: 24 rows, `time_key` 0–23, `hour_label` ("08:00"), `hour_12_label` ("8 AM"),
  `day_part` (Night 0–5, AM peak 6–9, Midday 10–15, PM peak 16–19, Evening 20–23) with
  `day_part_sort` for ordering, `is_peak`.
- Holidays exist only from `holidays_start_year` (`nb_01_setup_config`); lower it too if you load
  older trips.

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

Lakehouses created with **schemas** need three-part names (`lh_gold.dbo.fact_trip`); in a
`%%sql` cell keep `%%sql` on the first line and one statement per cell if a cell with two fails.

```sql
%%sql
OPTIMIZE lh_gold.dbo.fact_trip ZORDER BY (start_station_sk, start_date_key)
```

```sql
%%sql
VACUUM lh_gold.dbo.fact_trip RETAIN 168 HOURS
```

- `OPTIMIZE` compacts small files per partition into ~1 GB files (check `numFilesRemoved` /
  `numFilesAdded`, or `DESCRIBE DETAIL` before/after); `ZORDER BY` co-locates rows with similar
  station and date so filters on those columns skip files. Fabric also accepts
  `… ZORDER BY (…) VORDER` to rewrite existing files with V-Order.
- `VACUUM` deletes files no longer referenced by the current version and older than 7 days
  (also the time-travel limit). Right after the first `OPTIMIZE` it deletes nothing — add
  `DRY RUN` to preview.
- [ ] V-Order for gold writes: `nb_32` sets `spark.sql.parquet.vorder.default = true` for its
      session (newer runtimes: `spark.sql.parquet.vorder.enabled`). To apply it to every notebook,
      add the property to `env_bikeshare` → **Spark properties** and publish.
- [ ] Time a typical report query (e.g. trips by station by month) on the SQL analytics endpoint
      before and after `OPTIMIZE`; put the numbers in the README.

### 3.6 Checks (one `%%sql` cell each)

```sql
-- fact row count = silver valid row count, per month
SELECT coalesce(s.month, f.month) AS month, s.n AS silver_trips, f.n AS fact_trips,
       CASE WHEN s.n = f.n THEN 'OK' ELSE 'MISMATCH' END AS check
FROM (SELECT _source_month AS month, count(*) n FROM lh_silver.dbo.trips GROUP BY 1) s
FULL OUTER JOIN (SELECT trip_month AS month, count(*) n FROM lh_gold.dbo.fact_trip GROUP BY 1) f
  ON s.month = f.month
ORDER BY month
```

```sql
-- foreign keys that are NULL or point to no dimension row (expect 0;
-- weather_hour_key may miss the newest hours — the weather archive lags ~6 days)
SELECT 'null fk' AS check, count(*) AS n FROM lh_gold.dbo.fact_trip
 WHERE start_date_key IS NULL OR end_date_key IS NULL OR start_time_key IS NULL
    OR start_station_sk IS NULL OR end_station_sk IS NULL OR weather_hour_key IS NULL
UNION ALL SELECT 'orphan start_date_key', count(*) FROM lh_gold.dbo.fact_trip f
  LEFT ANTI JOIN lh_gold.dbo.dim_date d ON f.start_date_key = d.date_key
UNION ALL SELECT 'orphan start_station_sk', count(*) FROM lh_gold.dbo.fact_trip f
  LEFT ANTI JOIN lh_gold.dbo.dim_station s ON f.start_station_sk = s.station_sk
UNION ALL SELECT 'orphan weather_hour_key', count(*) FROM lh_gold.dbo.fact_trip f
  LEFT ANTI JOIN lh_silver.dbo.weather_hourly w ON f.weather_hour_key = w.weather_hour_key
```

```sql
-- SCD2 invariants (expect 0 each; nb_31 also fails the run if any is broken)
SELECT 'stations with >1 current version' AS rule, count(*) AS violations FROM (
  SELECT station_id FROM lh_gold.dbo.dim_station WHERE is_current GROUP BY 1 HAVING count(*) > 1)
UNION ALL SELECT 'duplicate station_sk', count(*) FROM (
  SELECT station_sk FROM lh_gold.dbo.dim_station GROUP BY 1 HAVING count(*) > 1)
UNION ALL SELECT 'valid_from >= valid_to', count(*) FROM lh_gold.dbo.dim_station WHERE valid_from >= valid_to
UNION ALL SELECT 'overlapping versions', count(*) FROM lh_gold.dbo.dim_station a
  JOIN lh_gold.dbo.dim_station b ON a.station_id = b.station_id AND a.station_sk < b.station_sk
   AND a.valid_from < b.valid_to AND b.valid_from < a.valid_to
```

For the manual SCD2 test (3.3), append a copy of the latest snapshot dated +1 day with one
capacity changed, run `nb_31`, check the two versions, then **delete the fake snapshot and run
`nb_31` and `nb_32` with `full_reload = True`**.

**Done when:** `fact_trip` row count = silver valid row count, no NULL foreign keys, SCD2 test passes.

---

## Phase 4 — Real-time: Eventstream, Eventhouse, Activator

**Goal:** live station availability streaming into KQL, with a live dashboard and alerts.
**Effort:** 2–3 days

### 4.1 Eventhouse & Eventstream

- [ ] **+ New item → Eventhouse** `eh_bikeshare` (creates a KQL database of the same name).
      In its settings keep **Minimum consumption / Always-On off**, so it pauses when idle.
- [ ] **+ New item → Eventstream** `es_station_status`:
      - Source: **Use custom endpoint** → source name `poller`; leave **Schema association**
        unchecked (the table schema comes from the JSON).
      - Destination: **Eventhouse** → ingestion mode **Event processing before ingestion**
        (cannot be changed later) → workspace `bikeshare-dev`, Eventhouse and KQL database
        `eh_bikeshare`, table **Create new** → `StationStatus` (case-sensitive), format **JSON**.
      - The destination must be **connected** to the stream on the canvas (drag from the stream box
        to the destination box), otherwise it shows *"This operation is missing an input to work"*
        and **Save** stays disabled.
      - **Publish**.
- [ ] Copy the connection string: click the `poller` source → **Details → Event Hub → SAS Key
      Authentication → Connection string–primary key** (copy icon). It must start with
      `Endpoint=sb://` and end with `;EntityPath=<event hub name>`. Do **not** click the
      regenerate (↻) icons — they invalidate the key everywhere it is used.
- [ ] `cp poller/.env.example poller/.env` and paste it as `EVENTSTREAM_CONN_STR=...`
      (one line, no quotes). `poller/.env` is git-ignored — never commit it.

### 4.2 Poller (`poller/poller.py`)

The poller pulls the public GBFS `station_status` feed (~2,500 stations, refreshed every ~60 s;
URL resolved from `gbfs.json`) and pushes the records to the Eventstream custom endpoint over the
Event Hubs protocol (`azure-eventhub` library — no Azure subscription needed).

It sends **only new reports**: a station is sent when its `last_reported` changed since the
previous poll. About 30% of each poll is an exact repeat of the previous one (measured); sending
those would waste capacity and inflate per-hour sample counts. State is in memory, so the first
poll of every run sends all stations once.

```bash
pip install -r poller/requirements.txt          # azure-eventhub, requests, python-dotenv
python poller/poller.py --dry-run --max-polls 2  # no Fabric needed: print what would be sent
python poller/poller.py --max-polls 1            # one real poll → ~2,520 events
python poller/poller.py --minutes 60             # stream for an hour (Ctrl+C stops early)
```

Options: `--minutes` / env `RUN_MINUTES` (stop after N minutes), `--max-polls`, `--dry-run`.
A failed poll (network blip) is logged and retried next cycle; SIGTERM / Ctrl+C close the
connection cleanly.

> Nested fields (e.g. `vehicle_types_available`) — either flatten in the poller or keep as
> `dynamic` in KQL and `mv-expand` when needed.

### 4.2b Run the poller on demand from GCP (Cloud Run job, optional)

A **Cloud Run job** runs the container until `RUN_MINUTES` is reached and stops — you pay only
while it streams. `poller/Dockerfile` builds the image.

```bash
PROJECT=<gcp-project>; REGION=us-east1
PROJECT_NUMBER=$(gcloud projects describe $PROJECT --format='value(projectNumber)')
gcloud services enable run.googleapis.com artifactregistry.googleapis.com secretmanager.googleapis.com

# connection string → Secret Manager (read from .env, never typed or printed)
grep '^EVENTSTREAM_CONN_STR=' poller/.env | cut -d= -f2- | tr -d '\n' | \
  gcloud secrets create eventstream-conn --data-file=-
gcloud secrets add-iam-policy-binding eventstream-conn \
  --member=serviceAccount:${PROJECT_NUMBER}-compute@developer.gserviceaccount.com \
  --role=roles/secretmanager.secretAccessor

# build locally and push (avoids Cloud Build permissions — see note below)
gcloud artifacts repositories create cloud-run-source-deploy --repository-format=docker --location=$REGION
IMG=$REGION-docker.pkg.dev/$PROJECT/cloud-run-source-deploy/bikeshare-poller:v1
podman build -t $IMG poller/            # or docker build
gcloud auth print-access-token | podman login -u oauth2accesstoken --password-stdin $REGION-docker.pkg.dev
podman push $IMG

gcloud run jobs deploy bikeshare-poller --region $REGION --image $IMG \
  --set-secrets EVENTSTREAM_CONN_STR=eventstream-conn:latest --set-env-vars RUN_MINUTES=60 \
  --task-timeout 75m --max-retries 0 --cpu 1 --memory 512Mi
```

Run / stop:

```bash
gcloud run jobs execute bikeshare-poller --region $REGION                                    # 60 min
gcloud run jobs execute bikeshare-poller --region $REGION --update-env-vars RUN_MINUTES=180  # this run: 3 h
gcloud run jobs executions cancel <execution-name> --region $REGION                          # stop early
```

To update: build and push a new tag, then `gcloud run jobs update bikeshare-poller --image <new tag>`.
A new connection string: `gcloud secrets versions add eventstream-conn --data-file=-`.

> **`--source` deploys on new projects:** `gcloud run jobs deploy --source poller/` fails with
> *"…-compute@developer.gserviceaccount.com does not have storage.objects.get access"* because
> Cloud Build runs as the default compute service account. Either build locally as above, or grant
> that account `roles/cloudbuild.builds.builder` on the project (a project-wide permission change).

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

- [ ] Create a **materialized view** for hourly rollups — early, so it collects history
      (`backfill=true` also summarises rows already in the table):

```kusto
.create materialized-view with (backfill=true) StationStatusHourly on table StationStatus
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

**Station lookup in KQL.** `StationStatus` has no names or coordinates; they come from
`lh_gold.dim_station` through a OneLake shortcut (no copy):

- [ ] KQL database `eh_bikeshare` → **+ New → OneLake shortcut** → `lh_gold` → Tables → dbo →
      `dim_station`. Then, in a query window connected to the database:

```kusto
.create-or-alter function StationLookup() {
    external_table('dim_station')
    | where is_current and station_sk != -1
    | project station_id, short_name, name, lat, lon, capacity
}
```

**Real-Time Dashboard** `rtd_station_ops` (**+ New item → Real-Time Dashboard**, data source
`eh_bikeshare`; each tile: **Add visual** → type → query → **Run** → **Apply**):

- [ ] *Empty stations now* — **Map** (latitude/longitude = `lat`/`lon`, label `name`, one colour):

```kusto
StationStatus
| summarize arg_max(last_reported, *) by station_id
| where num_bikes_available == 0 and is_renting == 1
| join kind=inner StationLookup() on station_id
| project name, short_name, lat, lon, num_docks_available,
          reported = unixtime_seconds_todatetime(last_reported)
```

- [ ] *Bikes available (24h)* — **Line chart** (X `t`, Y `bikes_available`, data labels off). Only
      5-minute buckets in which the poller was running are kept: the first poll of a run also sends
      stations whose last report is hours old, which otherwise draw a near-zero line across the day.

```kusto
StationStatus
| extend ts = unixtime_seconds_todatetime(last_reported)
| where ts > ago(24h)
| summarize arg_max(ts, num_bikes_available) by station_id, t = bin(ts, 5m)
| summarize bikes_available = sum(num_bikes_available), stations = count() by t
| where stations > 1000          // only buckets where the poller was running
| project t, bikes_available
| order by t asc
```

- [ ] *Top 10 stations by minutes empty (today, NYC)* — **Bar chart** (X `name`, Y
      `minutes_empty`). Minutes are weighted by the minutes the poller actually ran in each hour
      (`observed_min`); `samples_empty / samples * 60` would count a 30-minute run — and a stale
      report from an earlier hour — as full hours. Many stations tie after a short run.

```kusto
let nyc_today = datetime_local_to_utc(startofday(datetime_utc_to_local(now(), 'America/New_York')), 'America/New_York');
let coverage = StationStatus
    | extend polled = unixtime_seconds_todatetime(feed_last_updated)
    | where polled >= nyc_today
    | summarize observed_min = dcount(bin(polled, 1m)) by hour = bin(polled, 1h);
StationStatusHourly
| where hour >= nyc_today
| join kind=inner coverage on hour
| summarize minutes_empty = round(sum(samples_empty * 1.0 / samples * observed_min), 0) by station_id
| top 10 by minutes_empty
| join kind=inner StationLookup() on station_id
| project name, minutes_empty
| order by minutes_empty desc
```

- [ ] **Manage → Auto refresh** on (default 1 minute); **Save**.

**Activator alert** — a watch-list tile (*Watch list: empty > 15 min*, **Table**) plus a rule on it:

```kusto
let watch = dynamic(["<short_name>", "<short_name>", "<short_name>"]);
StationStatus
| extend ts = unixtime_seconds_todatetime(last_reported)
| where ts > ago(3h)
| join kind=inner (StationLookup() | where short_name in (watch)) on station_id
| summarize arg_max(ts, num_bikes_available, is_renting),
            last_with_bikes = maxif(ts, num_bikes_available > 0) by station_id, name
| where ts > ago(10m)                                   // only while fresh data arrives
| where num_bikes_available == 0 and is_renting == 1
| extend minutes_empty = datetime_diff('minute', now(), coalesce(last_with_bikes, ago(3h)))
| where minutes_empty > 15
| project name, minutes_empty
```

- [ ] Select the tile → **Add alert**: run query every 5 minutes; check *On each event when*,
      grouping field `name`, `minutes_empty` *is greater than* 15; action email or Teams
      (headline/notes with the `name` / `minutes_empty` tags); save to a new Activator item
      `act_station_alerts`.
- [ ] Test: put stations that are empty right now in the watch list and run the poller — a
      message arrives within ~5–10 minutes. With *Every time the condition is met* it repeats every
      5 minutes per station; use *Becomes greater than* to alert once per crossing.
- [ ] **Stop the rule** in `act_station_alerts` between demos — it re-runs its query every 5
      minutes and uses capacity even when the poller is off (and then finds nothing, because of
      the 10-minute freshness check).

### 4.5 Bring real-time data into gold (lambda merge) — notebook `nb_33_gold_fact_station_status`

OneLake availability is used on the **raw `StationStatus` table** (materialized views may not
offer it), and the hourly fact is built in Spark — which also allows weighting by polled minutes
and NYC-local keys.

- [ ] KQL database → table `StationStatus` → turn on **OneLake availability**. Only data ingested
      afterwards is mirrored, in batches (minutes to hours of delay).
- [ ] `lh_gold` → Tables → dbo → **⋯ → New shortcut → Microsoft OneLake** → `eh_bikeshare` →
      Tables → `StationStatus` (if it gets another name, set the notebook's `source_table`).
- [ ] Notebook `nb_33_gold_fact_station_status` (source: `notebooks/nb_33_gold_fact_station_status.py`)
      → `lh_gold.fact_station_status_hourly`, grain **station × UTC hour**:
      - drops retired-station placeholders (`last_reported` ≈ 1970) and duplicate reports
        (`station_id` + `last_reported`, resent after each poller restart);
      - ignores reports of stations **not in service** (`is_installed = 0` or `is_renting = 0`):
        they show 0 bikes all day and would top every "most empty" list;
      - `observed_min` = distinct minutes of the hour in which the poller polled
        (`feed_last_updated`); hours nobody polled get no row;
      - `avg_bikes`, `min_bikes`, `avg_docks`, `samples`, `samples_empty`, `samples_full`,
        `minutes_empty` / `minutes_full` = `samples_empty|full / samples * observed_min`;
      - `date_key` / `time_key` in **New York local time** (matching `dim_date`, `dim_time` and
        trips); `station_sk` = the `dim_station` version valid on that date, `-1` if unknown;
      - incremental: recomputes from 2 hours before the newest hour (late data) and replaces that
        range; `full_reload = True` rebuilds; fails on duplicate station × hour rows.
- [ ] Check:

```sql
%%sql
SELECT date_key, time_key, count(*) AS stations, max(observed_min) AS observed_min,
       sum(CASE WHEN station_sk = -1 THEN 1 ELSE 0 END) AS unknown_station,
       round(sum(minutes_empty)) AS station_minutes_empty
FROM lh_gold.dbo.fact_station_status_hourly
GROUP BY 1, 2 ORDER BY 1 DESC, 2 DESC
```

> Two hourly summaries now exist: `StationStatusHourly` (KQL, for the live dashboard) and
> `fact_station_status_hourly` (gold, for Power BI with trips and weather).

> **Capacity tip:** run the poller only for demo windows (a few days to a couple of weeks), not
> 24/7.

**Done when:** the dashboard updates live while the poller runs, an Activator alert fires on a
test condition, and `fact_station_status_hourly` has rows.

---

## Phase 5 — Semantic model & Power BI report

**Goal:** a Direct Lake semantic model with advanced DAX and a polished 5-page report.
**Effort:** 3–4 days

**Direct Lake rules that shape this phase:**

- A model created from `lh_gold` (Direct Lake on SQL endpoint) sees **only `lh_gold`**. Weather
  lives in `lh_silver`, the run log in `lh_bronze`, so they are brought into gold first (5.0).
- **No calculated columns** on Direct Lake tables. Sort keys and bands are computed in notebooks.
  Calculation groups, field parameters and what-if parameters *are* allowed (they are calculated
  tables that don't reference Direct Lake tables).
- The model is edited in the browser (**Open data model**) or in **Power BI Desktop** (Windows only)
  through *live edit*. Desktop is the easier tool for the calculation group, field parameter and
  what-if parameter. With no Windows machine, edit the model's TMDL under
  `fabric/sm_bikeshare.SemanticModel/` in Git and **Update** the workspace from Source control.

### 5.0 Report-ready gold tables — notebook `nb_34_gold_report_prep`

Source: `notebooks/nb_34_gold_report_prep.py`.

| Table | Grain | Contents |
|---|---|---|
| `dim_weather_hour` | hour | `weather_hour_key` and the weather columns of `lh_silver.weather_hourly`, `precip_category` / `temp_band` (NULL → `unknown`), sort keys `precip_sort`, `temp_band_sort`, `is_wet` |
| `dim_region` | GBFS region | `region_id`, `region_name` (from the GBFS `system_regions` feed, `Region <id>` if missing) |
| `rls_user_region` | user × region | `user_upn` (lower case), `region_id`, from the `rls_map` parameter |

> The guide's earlier "borough" idea does not work: GBFS has no borough, only `region_id`
> (Citi Bike regions such as the NYC, Jersey City and Hoboken districts). RLS filters on region.

- [ ] Build and import: `python3 scripts/build_notebooks.py`, then **Import → Notebook** →
      `dist/notebooks/nb_34_gold_report_prep.ipynb`; default lakehouse `lh_bronze`; check the
      Parameters tag on the second cell.
- [ ] Run it once with `rls_map = '{}'`. Look at `dim_region`, then set
      `rls_map = '{"<your UPN>": ["<one region_id>"]}'` and run it again. (A list with `"*"` means
      all regions.)
- [ ] `lh_gold` → Tables → dbo → **⋯ → New shortcut → Microsoft OneLake**:
      - `lh_bronze` → Tables → dbo → `etl_run_log`
      - `lh_silver` → Tables → dbo → `dq_metrics`
- [ ] Commit the workspace (the notebook and the shortcuts go to Git).

### 5.1 Semantic model `sm_bikeshare`

- [ ] `lh_gold` → **New semantic model** → name `sm_bikeshare`, workspace `bikeshare-dev`. Select:
      `dim_date`, `dim_time`, `dim_station`, `dim_region`, `dim_weather_hour`, `fact_trip`,
      `fact_station_status_hourly`, `etl_run_log`, `dq_metrics`, `rls_user_region`.
      **Leave out `StationStatus`** (the raw stream shortcut; the real-time dashboard covers it).
- [ ] Open the model (**Open data model** → Editing). Relationships, all **many-to-one, single
      direction**, dimension filters fact:

| From (many) | To (one) | Active |
|---|---|---|
| `fact_trip[start_date_key]` | `dim_date[date_key]` | yes |
| `fact_trip[end_date_key]` | `dim_date[date_key]` | **no** (role-playing, `USERELATIONSHIP`) |
| `fact_trip[start_time_key]` | `dim_time[time_key]` | yes |
| `fact_trip[start_station_sk]` | `dim_station[station_sk]` | yes |
| `fact_trip[end_station_sk]` | `dim_station[station_sk]` | **no** |
| `fact_trip[weather_hour_key]` | `dim_weather_hour[weather_hour_key]` | yes |
| `fact_station_status_hourly[date_key]` | `dim_date[date_key]` | yes |
| `fact_station_status_hourly[time_key]` | `dim_time[time_key]` | yes |
| `fact_station_status_hourly[station_sk]` | `dim_station[station_sk]` | yes |
| `dim_station[region_id]` | `dim_region[region_id]` | yes |

`etl_run_log`, `dq_metrics` and `rls_user_region` have no relationships.
- [ ] `dim_date` → **Mark as date table** → column `date`.
- [ ] **Sort by column**:

| Column | Sort by |
|---|---|
| `dim_date[month_name]`, `dim_date[month_short]` | `dim_date[month]` |
| `dim_date[year_month]` | `dim_date[year_month_key]` |
| `dim_date[day_name]`, `dim_date[day_short]` | `dim_date[day_of_week]` |
| `dim_time[hour_label]`, `dim_time[hour_12_label]` | `dim_time[time_key]` |
| `dim_time[day_part]` | `dim_time[day_part_sort]` |
| `dim_weather_hour[precip_category]` | `dim_weather_hour[precip_sort]` |
| `dim_weather_hour[temp_band]` | `dim_weather_hour[temp_band_sort]` |

- [ ] Hide every `*_key`, `*_sk` and sort column, `trip_month`, the whole `rls_user_region` table.
      Set *Summarize by = None* on numeric attributes that are not amounts (`hour`, `capacity`,
      `weather_code`, `day_of_week`…).
- [ ] Data categories: `dim_station[lat]` = Latitude, `dim_station[lon]` = Longitude.
- [ ] Model settings: **Discourage implicit measures** = on (needed for calculation groups).
- [ ] Commit: `sm_bikeshare.SemanticModel/` (TMDL) appears under `fabric/`.

### 5.2 Measures

Each `// ----` comment names the display folder and the **home table** (the table the measure is
listed under; it does not change the result). To add one: select the home table in the Data pane →
**New measure** → paste one definition (one measure per formula bar).

```dax
// ---- Trips (home: fact_trip) ----
Trips = COUNTROWS ( fact_trip )

Avg Duration (min) = AVERAGE ( fact_trip[duration_min] )

Total Distance (km) = SUM ( fact_trip[distance_km] )

Member Share % =
DIVIDE ( CALCULATE ( [Trips], fact_trip[member_type] = "member" ), [Trips] )

Trips Ending (by end date) =
CALCULATE ( [Trips], USERELATIONSHIP ( fact_trip[end_date_key], dim_date[date_key] ) )

// ---- Stations (home: fact_trip) ----
Departures = [Trips]                       // by the active start-station relationship

Arrivals =
CALCULATE ( [Trips], USERELATIONSHIP ( fact_trip[end_station_sk], dim_station[station_sk] ) )

Net Flow = [Arrivals] - [Departures]       // > 0: station fills up, < 0: runs empty

// ---- Weather (home: dim_weather_hour) ----
Avg Trips per Hour = DIVIDE ( [Trips], DISTINCTCOUNT ( fact_trip[weather_hour_key] ) )

Rain Impact % =
VAR WetRate = CALCULATE ( [Avg Trips per Hour], dim_weather_hour[is_wet] = TRUE () )
VAR DryRate = CALCULATE ( [Avg Trips per Hour], dim_weather_hour[precip_category] = "dry" )
RETURN DIVIDE ( WetRate, DryRate ) - 1

// ---- Ops (home: fact_station_status_hourly) ----
Station Empty Minutes = SUM ( fact_station_status_hourly[minutes_empty] )

Station Full Minutes = SUM ( fact_station_status_hourly[minutes_full] )

% Time Empty =
DIVIDE ( [Station Empty Minutes], SUM ( fact_station_status_hourly[observed_min] ) )

Avg Bikes Available = AVERAGE ( fact_station_status_hourly[avg_bikes] )

// ---- Health (home: etl_run_log) ----
Runs = COUNTROWS ( etl_run_log )

Failed Runs = CALCULATE ( [Runs], etl_run_log[status] = "Failed" )

Rows Quarantined = SUM ( dq_metrics[count] )

Last Pipeline Run (UTC) = MAX ( etl_run_log[ended_at] )

Last Trip Loaded = MAX ( fact_trip[started_at] )
```

- [ ] **Formats:** counts `#,0`; `%` measures percentage with 1 decimal; minutes `#,0`.
- [ ] **Display folders:** select a measure (Ctrl+click for several) → Properties → **Display
      folder** → type the folder name from its comment: *Trips*, *Stations*, *Weather*, *Ops*,
      *Health* (`Trips\Time` makes a subfolder). Wrong table? Change **Home table** in Properties.

> `Rain Impact %` compares trips per hour in wet vs dry hours. Wet hours are also more often at
> night and in winter, so it overstates the effect; mention that on the page (or filter to the
> same months / day part to compare fairly).

### 5.3 Calculation group `Time Intelligence`

Model view → **Calculation group** (Desktop live edit, or the web model editor). Name the column
`Time Calculation`. Items, in this order:

| Item | Expression |
|---|---|
| Current | `SELECTEDMEASURE ()` |
| YTD | `CALCULATE ( SELECTEDMEASURE (), DATESYTD ( dim_date[date] ) )` |
| PY | `CALCULATE ( SELECTEDMEASURE (), SAMEPERIODLASTYEAR ( dim_date[date] ) )` |
| YoY % | `VAR PY = CALCULATE ( SELECTEDMEASURE (), SAMEPERIODLASTYEAR ( dim_date[date] ) ) RETURN DIVIDE ( SELECTEDMEASURE () - PY, PY )` |
| Rolling 7D | `CALCULATE ( SELECTEDMEASURE (), DATESINPERIOD ( dim_date[date], MAX ( dim_date[date] ), -7, DAY ) )` |

- [ ] *YoY %* → **Dynamic format string** `"0.0%"`.
- [ ] YoY % and PY need trips in two years; with only a few recent months, show *Rolling 7D* and
      *YTD* first and add YoY once a year of history is loaded.

### 5.4 Other advanced features

- [ ] **Field parameter** `Breakdown by` (Modeling → New parameter → Fields): `fact_trip[rideable_type]`,
      `fact_trip[member_type]`, `dim_time[day_part]`, `dim_weather_hour[precip_category]`,
      `dim_region[region_name]`.
- [ ] **Dynamic title** (home: `fact_trip`, folder *Trips*):

```dax
Title Trips by Breakdown =
"Trips by " & LOWER ( SELECTEDVALUE ( 'Breakdown by'[Breakdown by], "category" ) )
```

Use it in a visual's **Title → fx → Field value**.
- [ ] **What-if parameter** `Rain (mm)` (Modeling → New parameter → Numeric range, 0 to 20,
      increment 0.5, default 0) and a regression of trips per hour on rainfall
      (home: `dim_date` like the other measures, folder *Weather*, format `0.0%`):

```dax
Est. Demand Change % at Rain =      // least-squares line: trips per hour vs rain (mm)
VAR Hours =
    FILTER (
        VALUES ( dim_weather_hour[weather_hour_key] ),
        NOT ISBLANK ( [Trips] )
            && NOT ISBLANK ( CALCULATE ( MAX ( dim_weather_hour[precip_mm] ) ) )
    )
VAR N        = COUNTROWS ( Hours )
VAR TotalX   = SUMX ( Hours, CALCULATE ( MAX ( dim_weather_hour[precip_mm] ) ) )
VAR TotalY   = SUMX ( Hours, [Trips] )
VAR TotalXY  = SUMX ( Hours, CALCULATE ( MAX ( dim_weather_hour[precip_mm] ) ) * [Trips] )
VAR TotalXX  = SUMX ( Hours, CALCULATE ( MAX ( dim_weather_hour[precip_mm] ) ) ^ 2 )
VAR Slope     = DIVIDE ( N * TotalXY - TotalX * TotalY, N * TotalXX - TotalX * TotalX )
VAR Intercept = DIVIDE ( TotalY - Slope * TotalX, N )
RETURN
    DIVIDE ( Slope * [Rain (mm) Value], Intercept )
```

> Variable names must not clash with DAX functions (names are case-insensitive: `SumX` = `SUMX`).
> The `LINESTX` version (`MAXX ( LINESTX ( … ), [Slope1] … )`) was rejected by the Fabric web
> editor, so the slope and intercept are computed directly.

- [ ] **Row-level security** role `Region` (Manage roles → `dim_region` → DAX editor):

```dax
[region_id] IN
    CALCULATETABLE (
        VALUES ( rls_user_region[region_id] ),
        rls_user_region[user_upn] = LOWER ( USERPRINCIPALNAME () )
    )
```

The filter flows `dim_region → dim_station → facts`. Trips at unknown stations
(`station_sk = -1`, no region) are hidden under the role.
Test in Desktop with **View as → Region + Other user**, or in the service with the model's
**Security → ⋯ → Test as role**. Workspace Admins/Members/Contributors bypass RLS, so the
role only restricts **Viewers** and people the report is shared with.

### 5.5 Report pages (`rpt_bikeshare`)

Build the report on `sm_bikeshare` (in the service: model → **Create a report**; in Desktop:
OneLake catalog → `sm_bikeshare` → **Connect**, then **Publish** to `bikeshare-dev`).

1. **Executive overview**: KPI cards (Trips, Avg duration, Member share %, Rain Impact %), trips
   trend by `dim_date[date]` with `Time Intelligence` as a slicer (Current / Rolling 7D / YTD),
   member vs casual split, a bar chart by **Breakdown by** with the dynamic title.
2. **Weather impact**: Avg Trips per Hour by `temp_band` and by `precip_category`; scatter of
   `dim_weather_hour[temp_c]` (axis) vs Avg Trips per Hour with `weather_hour_key` as the detail
   field; Rain Impact % card; `Rain (mm)` slider with the Est. Demand Change % card.
3. **Stations & flows**: map (`lat`/`lon`, size = Trips, colour = Net Flow, diverging); top 20
   stations by Departures / Arrivals / Net Flow; a **drill-through** page *Station detail*
   (drill-through field `dim_station[name]`): trips by hour, Net Flow by day part, empty minutes.
4. **Live operations**: matrix heatmap station × `dim_time[hour_label]` of `% Time Empty`
   (conditional formatting), top stations by Station Empty Minutes, Avg Bikes Available trend,
   a button/link to the Real-Time Dashboard `rtd_station_ops`.
5. **Data & pipeline health**: runs per day by status (`etl_run_log[started_at]`), Failed Runs
   card, latest run per notebook (table, Top N 1 by `ended_at`), Rows Quarantined by `rule` and
   `_source_month` from `dq_metrics`, cards Last Pipeline Run and Last Trip Loaded.

Finish:

- [ ] **Theme**: View → Themes → Browse → `docs/powerbi/bikeshare-theme.json`.
- [ ] **Bookmarks** "Members" / "Casual" / "All" (each with a `member_type` filter, *Data* only)
      and two buttons to toggle them on page 1.
- [ ] A **tooltip page** (Page information → Allow use as tooltip, canvas *Tooltip*) with trips by
      hour; use it on the station map and on the trend line.
- [ ] **Mobile layout** for page 1 (View → Mobile layout).
- [ ] **Map visual**: the Azure Maps visual must be allowed by the tenant (Admin portal → Tenant
      settings → *Use Azure Maps visual*); otherwise use the Filled/Shape map or a scatter of
      lon/lat.
- [ ] Commit: `rpt_bikeshare.Report/` appears under `fabric/`.

**Checks:**

- [ ] **Performance analyzer** on each page → the visuals' queries show **no DirectQuery** event
      (Direct Lake did not fall back). In the service: model settings → *Direct Lake behavior* =
      **Direct Lake only** makes a fallback fail visibly instead of silently.
- [ ] Trips on page 1 (no filter) = `SELECT count(*) FROM lh_gold.dbo.fact_trip`.
- [ ] `Departures` summed over all stations = `Arrivals` summed over all stations.
- [ ] Test as role `Region` shows only that region's stations and trips.

**Done when:** all pages work with slicers, the RLS test passes, and report visuals load in Direct
Lake mode (no DirectQuery fallback in Performance analyzer).

---

## Phase 6 — Orchestration, logging & monitoring

**Goal:** everything runs on a schedule, failures are visible and alert you.
**Effort:** 1–2 days

- [ ] Pipeline `pl_daily_orchestrator`:
      1. Invoke `pl_ingest_master`
      2. Silver notebooks (trips, weather, holidays, stations) — parallel where independent
      3. Gold notebooks (dims → dim_station SCD2 → facts → `nb_34_gold_report_prep`)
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
| Secrets | Eventstream connection string and service principal secrets go in `poller/.env` (git-ignored), GCP Secret Manager or GitHub secrets only. |
| Lakehouse schemas | With schemas on, tables are `lakehouse.dbo.table`. Two-part names in your own queries fail with `SCHEMA_NOT_FOUND` / `TABLE_OR_VIEW_NOT_FOUND` (the notebooks use `tbl()`, which handles it). |
| `%run` | Must be the only thing in its cell; `%%sql` cells contain only SQL. |
| Eventhouse wake-up | With always-on off, the first query or command after an idle period wakes the Eventhouse — it can take a minute or more. `.show operations` shows whether a slow command is still running. |
| OneLake availability | Only data ingested after it is turned on is mirrored, in batches; a notebook reading the shortcut right after a poller run may not see the newest rows yet — run `nb_33` again later (it recomputes the last 2 hours). |
| Activator | A rule keeps running its query on schedule even when the poller is off — stop it between demos. |
| Duplicate stream rows | Each poller run sends every station once at start, so rows with the same `station_id` + `last_reported` can repeat across runs; `arg_max(last_reported, *)` queries are unaffected. Empty the table with `.clear table StationStatus data` (before creating the materialized view). |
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
