# Build `pl_ingest_master` (metadata-driven ingestion pipeline)

The pipeline reads `lh_bronze.ingestion_config`, keeps the enabled sources, and runs the matching
ingestion notebook for each. To add a source later, you add a config row, a notebook and a
Switch case. The loop logic never changes.

```
lkp_config ──► flt_enabled ──► fe_sources (ForEach)
                                  └─► sw_source (Switch on @item().source)
                                        ├─ citibike_trips      → nb_10_ingest_trips
                                        ├─ weather_hourly      → nb_11_ingest_weather
                                        ├─ holidays            → nb_12_ingest_holidays
                                        ├─ station_information → nb_13_ingest_stations
                                        └─ Default             → fail_unknown_source
```

## Steps (in `bikeshare-dev` → New item → Data pipeline → `pl_ingest_master`)

### 1. Lookup `lkp_config`
- **Settings → Connection:** `lh_bronze` (Lakehouse)
- **Root folder:** Tables
- **Table:** `ingestion_config` (with lakehouse schemas enabled: `dbo.ingestion_config`)
- **First row only:** ☐ unchecked

### 2. Filter `flt_enabled` (on success of `lkp_config`)
- **Items:** `@activity('lkp_config').output.value`
- **Condition:** `@equals(item().enabled, true)`

### 3. ForEach `fe_sources` (on success of `flt_enabled`)
- **Items:** `@activity('flt_enabled').output.Value`
- **Sequential:** ☑ to start with. Each notebook activity starts its own Spark session, and
  sequential runs keep capacity usage low. Parallel runs also work, because `set_watermark`
  retries on Delta conflicts.

### 4. Inside the ForEach: Switch `sw_source`
- **Expression:** `@item().source`
- Add one **case** per source. Each case contains a single **Notebook** activity:

| Case value | Activity name | Notebook |
|---|---|---|
| `citibike_trips` | `nb_trips` | `nb_10_ingest_trips` |
| `weather_hourly` | `nb_weather` | `nb_11_ingest_weather` |
| `holidays` | `nb_holidays` | `nb_12_ingest_holidays` |
| `station_information` | `nb_stations` | `nb_13_ingest_stations` |

On **every** notebook activity, under **Settings → Base parameters**, add:

| Name | Type | Value |
|---|---|---|
| `pipeline_run_id` | String | `@pipeline().RunId` |

Set **General → Timeout** to `0.02:00:00` for `nb_trips` (large downloads) and `0.00:30:00`
for the others. Set **Retry** to 1.

- **Default** case: a **Fail** activity `fail_unknown_source` with message
  `@concat('No notebook mapped for source ', item().source)`.

### 5. Validate, save, run
1. **Validate**, then **Run**.
2. Check the run in the Monitoring hub. Each notebook's output shows `[source] Succeeded: {...}`.
3. In the SQL analytics endpoint of `lh_bronze`:

```sql
SELECT source, status, rows_out, message, started_at, ended_at
FROM etl_run_log ORDER BY started_at DESC;

SELECT source, watermark, updated_at FROM ingestion_config;
```

4. **Run it a second time.** It should finish quickly, and the trips notebook should log either
   the next months or `up to date`. Row counts for months already loaded must not change. This
   proves the loads are idempotent.

### 6. Schedule
Set **Schedule → Daily, 05:00** (your time zone). The station snapshot needs one run per day
to build the SCD2 history, and the other sources load only what is new.
