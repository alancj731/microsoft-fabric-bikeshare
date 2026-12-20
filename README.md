# Bike-Share Demand & Weather Analytics on Microsoft Fabric

[![CI](https://github.com/alancj731/microsoft-fabric-bikeshare/actions/workflows/ci.yml/badge.svg?branch=dev)](https://github.com/alancj731/microsoft-fabric-bikeshare/actions/workflows/ci.yml)

An end-to-end Microsoft Fabric project: public bike-share, weather and holiday data → medallion
lakehouse (bronze → silver → gold) → real-time station monitoring → Direct Lake Power BI report,
with every Fabric item under source control through Fabric Git integration.

See **[guide.md](guide.md)** for the full step-by-step plan.

## Highlights

- **Metadata-driven ingestion:** one pipeline loops over an `ingestion_config` table; adding or disabling a
  source is a config change, not a pipeline change.
- **Incremental and idempotent:** per-source watermarks, each load replaces only its own partition, and the
  watermark moves only after success, so re-runs never duplicate data.
- **Data-quality framework:** rule-based checks in silver send failing rows to a quarantine table and record
  counts per rule in `dq_metrics`; the rules live in `src/bikeshare` with 15 pytest unit tests.
- **SCD Type 2** station dimension built with Delta `MERGE`, replaying daily snapshots in date order.
- **Real-time path:** a GBFS poller on Cloud Run → Eventstream → Eventhouse (KQL materialized view for hourly
  rollups) → Real-Time Dashboard and an Activator email alert when a watched station is empty for over 15 min.
- **Batch and streaming in one model:** the Eventhouse table is shortcut into `lh_gold` via OneLake and rolled
  up into `fact_station_status_hourly`, next to the batch `fact_trip`.
- **Star schema** with two fact grains and role-playing date and station dimensions (start / end).
- **Direct Lake semantic model** with a calculation group (time intelligence), a field parameter, a what-if
  parameter (rain), row-level security by region, and a drill-through station page.
- **Orchestration and alerting:** one scheduled pipeline runs ingest → silver → gold → freshness check → model
  refresh every day, retries failed notebooks, and posts to Slack if the run fails.
- **Run auditing:** every notebook run writes to `etl_run_log`, shown on an ops-health report page alongside the
  DQ metrics.

## Architecture

```mermaid
flowchart LR
  subgraph SRC["Public sources"]
    trips["Citi Bike trip files<br/>monthly zip"]
    weather["Open-Meteo<br/>hourly weather"]
    hol["Nager.Date<br/>US holidays"]
    gbfs["Citi Bike GBFS<br/>live feed"]
  end

  subgraph GCP["Google Cloud"]
    poller["Cloud Run job<br/>poller.py · every 60 s"]
  end

  subgraph FAB["Microsoft Fabric workspace"]
    orch["pl_daily_orchestrator → pl_daily_run<br/>daily 05:00 ET · runs the whole batch path"]

    subgraph BATCH["Batch path"]
      pl["pl_ingest_master<br/>config-driven ForEach"]
      bronze[("lh_bronze<br/>raw files + raw Delta<br/>ingestion_config · etl_run_log")]
      silver[("lh_silver<br/>clean, typed, conformed<br/>quarantine · dq_metrics")]
      gold[("lh_gold<br/>star schema<br/>dims · fact_trip · fact_station_status_hourly")]
    end

    subgraph RT["Real-time path"]
      es["es_station_status<br/>Eventstream"]
      eh[("eh_bikeshare<br/>KQL DB · StationStatus")]
      rtd["rtd_station_ops<br/>Real-Time Dashboard"]
      act["act_station_alerts<br/>Activator: station empty over 15 min"]
    end

    subgraph BI["Serving"]
      sm["sm_bikeshare<br/>Direct Lake model · RLS by region"]
      rpt["rpt_bikeshare<br/>Power BI report · 6 pages"]
    end
  end

  email["Email alert"]
  slack["Slack alert"]
  git["GitHub repo<br/>fabric/ · notebooks/ · src/ · tests/"]

  orch --> pl
  orch -->|"on failure"| slack

  trips --> pl
  weather --> pl
  hol --> pl
  gbfs -->|"station_information"| pl
  gbfs -->|"station_status"| poller

  pl -->|"nb_10–13 ingest"| bronze
  bronze -->|"nb_20–23 · DQ rules"| silver
  silver -->|"nb_30–34 · SCD2 MERGE"| gold

  poller -->|"Event Hub protocol"| es
  es --> eh
  eh --> rtd
  eh -->|"KQL every 5 min"| act
  act --> email

  eh -.->|"OneLake shortcut → nb_33 hourly rollup"| gold
  bronze -.->|"shortcut: etl_run_log"| gold
  silver -.->|"shortcut: dq_metrics"| gold

  gold -->|"Direct Lake"| sm
  sm --> rpt

  git <-.->|"Fabric Git integration"| FAB

  classDef src fill:#eef2f7,stroke:#64748b,color:#111
  classDef bronzeC fill:#f3e0cc,stroke:#a0622d,color:#111
  classDef silverC fill:#e5e7eb,stroke:#6b7280,color:#111
  classDef goldC fill:#fbefc2,stroke:#b8860b,color:#111
  classDef rtC fill:#dbeafe,stroke:#2563eb,color:#111
  classDef biC fill:#dcfce7,stroke:#16a34a,color:#111
  class trips,weather,hol,gbfs,poller,email,slack,git src
  class orch,pl,bronze bronzeC
  class silver silverC
  class gold goldC
  class es,eh,rtd,act rtC
  class sm,rpt biC
```

Solid arrows are data loads, pipeline calls and alerts; dotted arrows are OneLake shortcuts (no data copied) and Git sync.

## Screenshots

### Power BI report (`rpt_bikeshare`)

| Overview | Weather |
|---|---|
| ![Overview page](docs/screenshots/report-pages/report-overview.png) | ![Weather page](docs/screenshots/report-pages/report-weather.png) |
| Trip KPIs, trips over time, member vs casual, with time-window and breakdown selectors | Demand by temperature band and precipitation, hourly trips vs temperature, what-if rain slider |
| **Stations** | **Station detail** (drill-through) |
| ![Stations page](docs/screenshots/report-pages/report-stations.png) | ![Station detail page](docs/screenshots/report-pages/report-station-details.png) |
| Stations plotted by trips, departures / arrivals / net flow per station; right-click a row to drill through | One station: departures vs arrivals by hour, net flow by day part, daily trend |
| **Live ops** | **Pipeline health** |
| ![Live ops page](docs/screenshots/report-pages/report-live-ops.png) | ![Pipeline health page](docs/screenshots/report-pages/report-pipeline-health.png) |
| From the real-time feed: % of time empty by station and hour, most-empty stations, average bikes by hour | From `etl_run_log` and `dq_metrics`: run log, failed runs, rows quarantined by DQ rule |

### Semantic model (`sm_bikeshare`)

![Semantic model view](docs/screenshots/semantic-model/model-view.png)

Star schema in Direct Lake: `fact_trip` and `fact_station_status_hourly` share `dim_date`, `dim_time` and
`dim_station`, and `fact_trip` also joins `dim_weather_hour`. Start and end date / station are role-playing
relationships (one active, one inactive, switched with `USERELATIONSHIP`). `dim_region` filters stations; the `Region`
RLS role filters it by looking up the signed-in user in `rls_user_region` (no relationship needed). `etl_run_log`
and `dq_metrics` stand alone for the Pipeline health page.

### Daily pipeline (`pl_daily_run`)

![pl_daily_run design](docs/screenshots/pipeline/pl-daily-run-canvas.png)

Ingestion runs first (`pl_ingest_master`), then the silver and gold notebooks in dependency order, in parallel where
possible. `nb_40_freshness_check` stops the run if the trip data is stale or too many rows are quarantined, so the
semantic model is refreshed only after every check passes. `wait_for_spark` gives the ingest Spark session time to
close, because a small capacity cannot start another one straight away.

A successful run:

![pl_daily_run with every step succeeded](docs/screenshots/pipeline/pl-daily-run-success.png)

### Failure alert (`pl_daily_orchestrator`)

![pl_daily_orchestrator after a failed run](docs/screenshots/pipeline/pl-daily-orchestrator-failure.png)

`pl_daily_orchestrator` runs on the daily schedule and wraps `pl_daily_run`. If any step inside fails, the On fail path
posts the run ID to Slack through an incoming webhook, then `mark_failed` makes the pipeline itself show as failed. The
webhook URL is kept in a Fabric connection, not in this repo. An alert from another failed run:

![Slack message with the failed run ID](docs/screenshots/pipeline/failure-alert-slack.png)

## Status

| Phase | Status |
|---|---|
| 0 — Workspace & repo setup | ✅ done: workspace synced to this repo via Fabric Git integration |
| 1 — Bronze ingestion (metadata-driven) | ✅ done: `pl_ingest_master` runs daily as the first step of `pl_daily_run` |
| 2 — Silver: cleaning & data quality | ✅ done |
| 3 — Gold: star schema & SCD Type 2 | ✅ done |
| 4 — Real-time: Eventstream, Eventhouse, Activator | ✅ done (poller runs on demand) |
| 5 — Semantic model & Power BI report | ✅ done |
| 6 — Orchestration, logging & monitoring | ✅ done: `pl_daily_orchestrator` runs the full pipeline daily at 05:00 ET, with run log, Pipeline health page, freshness check and Slack failure alert |
| 7 — CI & portfolio polish | ✅ done: Fabric Git integration, unit tests and a GitHub Actions CI workflow |

The project runs in a single development workspace (`bikeshare-dev`). Deployment to a separate production workspace is
out of scope.

## Repository layout

```
notebooks/          Fabric notebooks as percent-format .py (source of truth until imported)
scripts/
  build_notebooks.py   notebooks/*.py → dist/notebooks/*.ipynb for Fabric import
  run_local.py         run a notebook on local Spark + Delta for testing
docs/
  pl_ingest_master.md  how to build the metadata-driven ingestion pipeline
fabric/             Fabric Git integration folder (workspace items are synced here)
src/bikeshare/      unit-testable transformation code (Phase 2)
tests/              pytest tests (Phase 2)
poller/             GBFS → Eventstream producer (Phase 4)
```

## Bronze layer (Phase 1)

| Notebook | Source | Target table (`lh_bronze`) | Incremental by |
|---|---|---|---|
| `nb_01_setup_config` | — | `ingestion_config`, `etl_run_log` | — |
| `nb_10_ingest_trips` | Citi Bike monthly trip files | `citibike_trips_raw` | month (`_source_month`) |
| `nb_11_ingest_weather` | Open-Meteo archive API | `weather_hourly_raw` | date range (`_batch_id`) |
| `nb_12_ingest_holidays` | Nager.Date API | `holidays_raw` | year (`_year`) |
| `nb_13_ingest_stations` | GBFS `station_information` | `station_information_raw` | daily snapshot (`snapshot_date`) |

Every load replaces exactly its own partition and advances its watermark only after success, so
re-running never duplicates data. Every run writes a row to `etl_run_log`.

Local test run (Spark 3.5.3 + Delta 3.2.1): one Citi Bike month (2026-04) = 3,860,371 rows in
about 45 s. Re-running with a rewound watermark left the row count unchanged.
