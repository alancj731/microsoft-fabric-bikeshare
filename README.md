# Bike-Share Demand & Weather Analytics on Microsoft Fabric

An end-to-end Microsoft Fabric project: public bike-share, weather and holiday data → medallion
lakehouse (bronze → silver → gold) → real-time station monitoring → Direct Lake Power BI report,
all deployed through Git and CI/CD.

See **[guide.md](guide.md)** for the full step-by-step plan.

## Status

| Phase | Status |
|---|---|
| 0 — Workspace & repo setup | code ready, Fabric UI steps to do |
| 1 — Bronze ingestion (metadata-driven) | code ready, tested locally |
| 2–7 | not started |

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
