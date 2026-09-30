# Austin MetroBike Intelligence

A locally runnable data platform that turns genuine Austin MetroBike GBFS feeds into
operational data, availability forecasts, an API, and an interactive dashboard.

## Current scope

The genuine-data platform, typed FastAPI boundary, consumer-facing Streamlit dashboard,
and operations monitoring view are complete through Milestone 18. Genuine history is not
yet sufficient to train a production XGBoost model, so the product truthfully exposes
persistence baselines and suppresses recommendations when station inventory is stale.

Milestone 2 adds a reusable client for Austin's live GBFS 3.0 discovery, station
information, and station status feeds. It normalizes the published multilingual station
metadata, capacities, availability counts, and timestamps. The client returns the
publisher's TTL as `poll_after_seconds`; callers must wait at least that long before the
next snapshot rather than using a hard-coded polling interval.

Milestone 3 adds the independent availability collector. It stores raw GBFS documents,
normalized station metadata, and deduplicated status observations in SQLite; no Kafka,
Spark, or model service is required to collect the historical data needed for forecasting.

## Planned system

```
Austin MetroBike GBFS
        |
Python collector --> Kafka --> PySpark transformations --> PostgreSQL
                                                     \--> Parquet history
PostgreSQL/Parquet --> XGBoost training and inference --> FastAPI --> Streamlit
```

The collector will retrieve the public GBFS discovery document and its station feeds;
Kafka provides a durable event boundary; PySpark validates and enriches station status;
PostgreSQL serves curated operational data while Parquet retains analytical history;
XGBoost produces availability forecasts; FastAPI makes the results consumable; and
Streamlit provides an operator-friendly view.

## Quick start

1. Use Python 3.11–3.13 and create an isolated environment.
2. Install development dependencies: `python -m pip install -e ".[dev]"`.
   Pipeline work uses `python -m pip install -e ".[pipeline,dev]"`; dashboard-only host
   work can use `python -m pip install -e ".[dashboard,dev]"`.
3. Copy `.env.example` to `.env` and change local values as needed.
4. Run tests: `python -m pytest`.
5. Start local infrastructure when Docker Desktop is running: `docker compose up -d`.

## Run the genuine collector

The collector persists its database outside Git. To collect one genuine source snapshot:

```sh
python -m metrobike_intelligence.collector.service --database data/observations.sqlite3 --once
```

The long-running collector is an optional Compose profile, so plain `docker compose up`
does not start it. Start exactly one background instance with:

```sh
docker compose --profile collector up -d --build collector
```

It uses the source-published TTL between cycles and writes to the Docker-managed
`collector-data` volume. `restart: unless-stopped` brings it back after ordinary container
or Docker Desktop restarts. An explicit `docker compose --profile collector stop collector`
keeps it stopped until the start command is run again. Never use `down -v` when preserving
history, and do not run the host command above at the same time as the container.

Monitor durable counts, latest source/ingestion timestamps, SQLite integrity, freshness,
and Kafka backlog with:

```sh
docker compose --profile collector ps collector
docker compose exec -T collector python -m metrobike_intelligence.collector.status \
  --database /var/lib/metrobike/observations.sqlite3 --max-age-seconds 180
docker compose logs --tail=50 --no-color collector
```

Keep the live WAL-mode SQLite database in its named volume. Do not bind-mount it into macOS
while the container writes to it; use an SQLite backup/export for host-side inspection.

## Data quality monitoring

Every collection validates GBFS station metadata and status before normalized persistence.
Accepted records remain queryable in `station_observations`; invalid or duplicate records
are retained in `quarantined_records` with issue codes and details. The durable quality
counters are exposed through `SQLiteObservationStore.quality_counts()` for a future API or
monitoring job. Validation uses GBFS identifiers, coordinates, published TTL freshness,
inventory/capacity relationships, operating flags, and station-time uniqueness.

## PostgreSQL schema

Set a local `POSTGRES_PASSWORD` in ignored `.env`, then apply the versioned schema from a
container using the Compose service name (never `localhost`):

```sh
docker compose --profile database run --rm migrate
```

The schema stores stations, raw availability snapshots, normalized availability, historical
trips, pipeline runs, quality metrics, model versions, and forecasts. To safely copy the
existing genuine SQLite collector history after the database is running, execute from the
host with a host-reachable connection URL:

```sh
python -m metrobike_intelligence.storage.import_sqlite data/observations.sqlite3 \
  --database-url 'postgresql://metrobike:YOUR_LOCAL_SECRET@localhost:5432/metrobike'
```

Docker images and compose settings are multi-platform and use modest, single-node local
defaults suitable for an Intel Mac. Service volumes are intentionally ignored by Git.

## Kafka streaming infrastructure

Start only the broker and idempotent topic initializer:

```sh
docker compose --profile streaming up -d --wait kafka kafka-init
```

Host applications connect to `localhost:9092`. Containers on the Compose project network
`austin-metrobike-intelligence_default` connect to `kafka:29092`; the KRaft controller uses
the private, unpublished `kafka:29093` listener. The initializer creates:

- `metrobike.station-observations` with 3 partitions
- `metrobike.invalid-events` with 1 partition

Both use replication factor 1 for the single-node local environment. Broker logs are stored
in the named `kafka-data` volume. Stop streaming without deleting topics or collector data:

```sh
docker compose --profile streaming stop kafka
```

Restart with `docker compose --profile streaming up -d --wait kafka`; do not use
`docker compose down -v`, because `-v` intentionally deletes named volumes.

## Publish genuine observations

Enable Kafka delivery for a host-run collector with:

```sh
python -m metrobike_intelligence.collector.service \
  --database data/observations.sqlite3 \
  --kafka-bootstrap-servers localhost:9092
```

Each newly accepted observation is committed to SQLite and a durable `kafka_outbox` in the
same transaction. The producer publishes versioned JSON to
`metrobike.station-observations`, keyed by stable station ID, and marks the outbox row only
after Kafka acknowledges delivery. If Kafka is unavailable, collection continues and the
event remains pending for the next cycle. Do not run multiple collector processes against
the same SQLite database.

## Spark Structured Streaming (Milestone 8)

The supported Spark runtime is the Docker image in `Dockerfile.spark`: Spark 3.5.3,
Scala 2.12, bundled Java/Python, and connector
`org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3`. Host Python 3.13 and a host Java
installation are not required. Allocate at least 5 GB to Docker Desktop for Kafka,
PostgreSQL and Spark together. Spark uses local[2], a 1 GB driver heap, a 2 GB container
limit, and two shuffle partitions. First startup downloads Maven dependencies into
the persistent `spark-ivy` cache (requires network access).

```sh
docker compose --profile streaming --profile processing build spark
docker compose --profile streaming --profile processing up -d spark
docker compose logs -f spark
docker compose stop spark
```

For a bounded catch-up and restart verification, run this twice, sequentially:

```sh
docker compose --profile streaming --profile processing run --rm --no-deps spark \
  /app/src/metrobike_intelligence/streaming/spark_job.py --available-now
```

Run actual Spark tests (synthetic fixtures in temporary files, never production Kafka):

```sh
docker compose --profile streaming --profile processing run --rm --no-deps spark /app/spark_checks.py
```

The job consumes `kafka:29092`, normalizes v1 timestamps to UTC and station IDs by trimming
whitespace, validates required fields/types, IDs, timestamp order and nonnegative counts.
It preserves raw JSON and Kafka topic/partition/offset for investigations. Capacity and
coordinates are absent from the v1 event and cannot be checked here. Boolean operating
flags are independently validated; closed stations are not automatically invalid.

Accepted records go to `/state/accepted`, invalid records with error codes to
`/state/quarantine`. Separate checkpoints under `/state/checkpoints` and both Parquet
outputs share the persistent `spark-state` volume. Keep outputs and checkpoints together;
never delete them to restart. Run only one job per checkpoint directory (stop the Compose
service before a bounded run). Kafka data loss raises an error rather than skipping offsets.

The ten-minute watermark is a lateness policy relative to the maximum observed source
event time, not wall-clock freshness. Accepted events deduplicate by event_id within this
window; later arrivals beyond the watermark may be dropped and are counted in Spark's
state-operator progress metrics. This is bounded deduplication, not a permanent uniqueness
guarantee. Invalid records are routed before watermarking. Each sink commits independently;
checkpoint recovery reconciles each on restart. Progress JSON is printed for bounded runs.

## Streaming persistence (Milestone 9)

The existing Spark processor commits validated history to Parquet first. The separate
`spark-persist` Structured Streaming job tails those committed files and transactionally
upserts PostgreSQL. It uses `postgres:5432` and libpq `PG*` environment variables; the
password comes from the ignored `.env`. Apply migrations before starting this writer:

```sh
docker compose --profile database build migrate
docker compose --profile database run --rm migrate
docker compose --profile streaming --profile processing build spark spark-persist
# First run the bounded Spark catch-up command above to initialize accepted Parquet.
docker compose --profile streaming --profile processing run --rm --no-deps spark-persist \
  /app/src/metrobike_intelligence/streaming/persistence_job.py --available-now
```

Repeat the bounded commands sequentially on smaller machines. For continuous operation,
after the archive exists, run `docker compose --profile streaming --profile processing
up -d spark spark-persist`. Allow at least 7 GB for Docker when running both Spark drivers,
Kafka and PostgreSQL. Each driver has a 1 GB heap, 2 CPU limit and 2 GB container limit.
Stop both with `docker compose stop spark spark-persist`. Run only one instance of each
job; stop the services before using their bounded commands. The collector remains separate.

PostgreSQL persistence uses one transaction per microbatch and a separate durable checkpoint
at `/state/checkpoints/postgres-v1`. Statement/connect timeouts bound database operations.
An error rolls back the batch and terminates the query without advancing its checkpoint;
restore database availability and rerun the same command to retry. The writer iterates rows
instead of collecting all history into driver memory, with at most 20 Parquet files per batch.

`station_availability` retains its unique `(station_id, source_reported_at)` key and gains
a unique UUID event ID. Upserts preserve the first stored observation and existing raw
snapshot links. `streaming_event_receipts` records first-seen Kafka coordinates and raw
event payloads atomically with the observation. Replays at another Kafka offset do not add
another logical observation. A reused UUID for a different station/time fails the batch.
The v1 event lacks station metadata and raw GBFS documents: newly seen stations are ID-only
rows with NULL metadata; snapshot links remain NULL until separately enriched. No values
are fabricated. Existing imported metadata and raw observations are preserved.

Guarantees: **at-least-once database delivery with idempotent logical observations**, not
exactly-once end-to-end. A crash after DB commit but before checkpoint completion can replay
a batch safely. PostgreSQL can lag Parquet; there is no atomic cross-store transaction.
Native Parquet sink logs/checkpoints prevent re-appending committed microbatches during
ordinary recovery, but arbitrary replay with new checkpoints or outside the watermark
horizon is not a permanent Parquet uniqueness guarantee. Analytical consumers should use
station/time identity when combining replayed archives. Late events excluded by the Spark
watermark are not promised database delivery; original history remains in the collector.
Preserve `spark-state`, its `_spark_metadata`, all checkpoints, and `postgres-data`.
Ordinary restarts retain them; `docker compose down -v` does not. Named volumes are not
backups or replication, and a single broker/database does not protect against disk loss.

Recovery test (synthetic fixtures confined to a temporary archive and disposable DB schema):

```sh
docker compose --profile streaming --profile processing run --rm --no-deps spark-persist \
  /app/spark_persistence_checks.py
```

This injects failure after a real DB commit, resumes the same Spark checkpoint twice,
and asserts one logical row. Host integration tests also cover transaction rollback,
alternate IDs for the same observation, repeated delivery and metadata preservation.

## Historical MetroBike trips (Milestone 10)

The official source is the City of Austin's
[Austin MetroBike Trips dataset](https://data.austintexas.gov/Transportation-and-Mobility/Austin-MetroBike-Trips/tyfh-5r8s/about_data),
Socrata dataset `tyfh-5r8s`. Its SODA resource API supports JSON at
`https://data.austintexas.gov/resource/tyfh-5r8s.json` and CSV by replacing `.json`
with `.csv`. A bulk CSV export is available at
`https://data.austintexas.gov/api/views/tyfh-5r8s/rows.csv?accessType=DOWNLOAD`.
The importer uses JSON keyset pagination by numeric `trip_id`; it does not download or
commit the multi-million-row export. An optional `SOCRATA_APP_TOKEN` in `.env` raises
API limits but is never committed.

Apply migrations, build the importer, and perform a bounded catch-up:

```sh
docker compose --profile database run --rm migrate
docker compose --profile historical build trip-ingest
docker compose --profile historical run --rm trip-ingest \
  python -m metrobike_intelligence.storage.trips --batch-size 1000 --max-records 10000
```

Omit `--max-records` to continue until the current source end. Later invocations resume
strictly after the durable `last_trip_id` in `historical_trip_ingestion_state`. Each page
and its high-water mark commit in one PostgreSQL transaction. `source_trip_id` is unique,
so replay is an upsert:

```sh
docker compose --profile historical run --rm trip-ingest \
  python -m metrobike_intelligence.storage.trips --start-after 0 --max-records 500
```

That reconciliation command re-reads a known range without lowering the durable cursor.
The source publishes only a dataset-level update time (its stated update frequency is
“Other”), not a per-row modification time. Numeric keyset ingestion detects new higher IDs,
but cannot prove that older rows were never edited or backfilled. Periodic full/range replay
is therefore required for reconciliation. Upserts make that replay safe.

Socrata exposes `checkout_datetime` as a timezone-free floating timestamp. The importer
interprets it as `America/Chicago` civil time and stores UTC; raw source JSON is retained
because the source cannot disambiguate the repeated daylight-saving hour (the normalizer
uses the first occurrence, Python `fold=0`). It derives
`ended_at` only from the published trip duration. Validation requires a positive numeric
trip ID, parseable checkout time, nonnegative duration resolving to whole seconds, and
consistent published month/year. Invalid rows enter `historical_trip_rejections` with
codes and full source payload. Pipeline runs retain source dataset ID, source update time,
source row count, cursor and match counts.

Historical kiosk IDs and names are preserved independently from current GBFS station IDs.
Linking is conservative: exact ID first, then a unique whitespace/case-normalized exact
name; ambiguous or fuzzy names remain NULL and report `unmatched`. This is necessary because
the current GBFS uses IDs such as `1`, while old trips use IDs such as `2497` and recent
trips use IDs such as `10010`. The live dataset also associates kiosk `2552` with both
`3rd/West` and `3rd & West`, plus many inconsistent return names. These are retained as
provenance, not silently collapsed into aliases. Query unmatched records with:

```sql
SELECT checkout_kiosk_id, checkout_kiosk_name, count(*)
FROM historical_trips
WHERE start_station_match = 'unmatched'
GROUP BY 1, 2 ORDER BY 3 DESC;
```

Trips represent completed journeys. They are stored separately from GBFS availability
snapshots and are never converted into bike or dock inventory labels.

## Analytics-ready station views (Milestone 11)

Migration 004 installs indexed PostgreSQL views. Apply it with the normal migration command,
then query these models directly:

```sql
SELECT * FROM analytics_current_station_availability ORDER BY station_id;
SELECT * FROM analytics_station_constraint_patterns
ORDER BY constrained_observation_count DESC, station_id LIMIT 20;
SELECT * FROM analytics_station_utilization_indicators ORDER BY station_id;
```

The views and their semantics are:

- `analytics_current_station_availability`: one latest observed row per station with physical
  inventory state, separate operational state, ingestion lag and source freshness.
- `analytics_station_inventory_history`: all observed GBFS inventory changes, previous bike
  delta, next observation, coverage classification and raw-snapshot linkage.
- `analytics_station_hourly_patterns`: Austin-local weekday/hour summaries of stored inventory
  observations, including sample size, observed days, empty/full rates and uncertain gaps.
- `analytics_station_constraint_patterns`: per-station ranking of weekday/hour buckets where
  at least one empty or full observation occurred.
- `analytics_station_status_changes`: adjacent observed changes to installed/renting/returning
  flags; it makes no claim about changes inside gaps.
- `analytics_trip_kiosk_hourly_trends`: checkout/return activity for original source kiosk
  identities, including unmatched historical kiosks.
- `analytics_station_utilization_indicators`: trip activity only for conservatively matched
  current stations, labeled `derived_trip_activity`.

Inventory models always label rows `observed_inventory`; trip models label them
`derived_trip_activity`. Current genuine coverage does not overlap in time: trips are from
December 2013 and inventory observations are from September 2026, so the views do not join
the two into contemporaneous labels or imply causality.

An inventory row is `empty` when observed `bikes_available = 0` and `full` when observed
`docks_available = 0`. The usable fill ratio excludes disabled bikes/docks and does not
substitute station capacity. Hourly rates divide by stored observation count, not elapsed
time. The collector deduplicates unchanged station timestamps, so intervals longer than
90 seconds are labeled `unobserved_or_unchanged`: they are never forward-filled and must
not be interpreted as outages. Constraint ranks can be unstable with small samples; always
inspect `observation_count` and `observed_local_days`.

Freshness uses the feed-level `source_status_updated_at`. `fresh` means at most 90 seconds
(three times the verified 30-second GBFS TTL), `delayed` means at most 10 minutes, and older
rows are `stale`. Austin-local patterns use `America/Chicago`, including daylight-saving
rules. Operational states are separate from physical empty/full states.

Migration 004 adds a covering station/time inventory index and a partial end-station trip
index. PostgreSQL may still prefer sequential scans for today's small tables; the indexes
support growth without forcing a worse plan. Use `EXPLAIN (ANALYZE, BUFFERS)` when measuring
queries, and treat reported local timings as measurements rather than performance guarantees.

## Forecasting feature dataset (Milestone 12)

Migration 005 stores reproducible dataset runs and row-level supervised features in
`feature_dataset_runs` and `station_forecast_features`. Use an explicit UTC cutoff so the
same inputs and configuration resolve to the same dataset UUID and atomically replace the
same rows on a rerun:

```sh
docker compose --profile database run --rm migrate
docker compose --profile features build feature-build
docker compose --profile features run --rm feature-build \
  python -m metrobike_intelligence.ml.features \
  --as-of 2026-09-29T09:17:10.792Z --label-tolerance-seconds 600
```

Each origin retains its station ID, observed capacity, current bike/dock and disabled
counts, operating flags, Austin-local hour and ISO weekday, three prior observations,
30/60/180-minute rolling counts and means, 180-minute extrema, previous-observation gap,
and bike/dock change per hour. `forecast_created_at` is the source row's ingestion time.
Lags and rolls include only facts ingested by that time, so a late-arriving older source
timestamp cannot leak into an earlier forecast. Capacity is calculated from that observation,
not today's station metadata.

Compatible trip features are counts of departures and arrivals, plus mean departure
duration, for the same station and Austin weekday/hour. They include only trips whose event
time precedes the origin and whose local ingestion completed by `forecast_created_at`.
This deliberately conservative provenance rule prevents a later backfill from appearing
in an earlier retrospective forecast. A future origin can use the backfill once it exists.

Labels are actual nearest station observations at 30, 60, 90, 120 and 180 minutes, within
the configured tolerance (10 minutes by default). The exact observation time and timing
error are retained. There is no interpolation or forward-fill. Missing outcomes remain
NULL; capacity changes or any non-operational observation from origin through target retain
the outcome for audit but set that horizon's `label_trainable_*` flag false. Gaps remain
visible in `seconds_since_previous` and rolling observation counts.

The genuine build at the cutoff above stored **270 rows across 86 stations**, spanning
2026-09-28 06:03:46.010Z through 2026-09-29 09:17:00.260Z. It had 184/99/14 rows with
one/two/three lags. The nearest-label policy produced **99 available and trainable
30-minute labels** (timing errors 148–404 seconds) and **zero labels** at 60, 90, 120 or
180 minutes. Previous-observation gaps ranged from 122 to 1,528 seconds. Trip features
were nonzero for zero rows because the genuine historical backfill was ingested after these
forecast origins. This coverage is insufficient for honest multi-horizon training; keep the
collector running and rebuild at a later explicit cutoff. Synthetic fixtures are used only
inside disposable test schemas.

## Forecasting baselines and evaluation (Milestone 13)

Migration 006 records deterministic evaluation runs and per-horizon results in
`baseline_evaluation_runs` and `baseline_evaluation_results`. Run all three baselines against
the latest successful feature dataset and publish the persistence baseline for application
consumption with:

```sh
docker compose --profile database run --rm migrate
docker compose --profile features build baseline-evaluate
docker compose --profile features run --rm baseline-evaluate \
  python -m metrobike_intelligence.ml.baselines \
  --dataset-id 8738eb36-64fc-568a-9831-29bfb46a1d1a
```

The baselines are deliberately simple and point-in-time safe:

- persistence predicts the origin's current bike and dock counts;
- recent rolling average uses the origin's leakage-controlled 60-minute averages and
  requires at least two observations in that window;
- historical same-hour averages station inventory for the forecast target's Austin-local
  hour using the chronological training partition only, with at least two matching rows.

Rows are sorted by forecast origin and split without shuffling: 60% train, 20% validation,
and 20% test. No target value is used to construct a predictor. Persistence and rolling
average require no fitting; the same-hour lookup is fitted from training origins only and
is frozen for validation and test. MAE and RMSE are computed separately for bikes and docks.
A baseline/horizon is scored only when train, validation, test and supported-prediction
counts each reach 10; otherwise all scores remain NULL with an explicit insufficiency reason.

Genuine evaluation `a5846e4a-8363-52c8-801e-e10721b16398` produced:

| Horizon | Genuine labels and split | Persistence | Recent rolling average | Historical same-hour |
| --- | --- | --- | --- | --- |
| 30 min | 99; 59 / 19 / 21 | validation and test bike/dock MAE 0.0000, RMSE 0.0000 | insufficient: 0 / 0 / 14 supported predictions | insufficient: 0 / 0 / 0 supported predictions |
| 60 min | 0; 0 / 0 / 0 | insufficient | insufficient | insufficient |
| 90 min | 0; 0 / 0 / 0 | insufficient | insufficient | insufficient |
| 120 min | 0; 0 / 0 / 0 | insufficient | insufficient | insufficient |
| 180 min | 0; 0 / 0 / 0 | insufficient | insufficient | insufficient |

The 30-minute train origins span only 08:33:56–08:35:31Z, validation
08:35:32–08:35:54Z, and test 08:35:55–08:36:29Z on 2026-09-29. Validation labels span
08:59:41–09:01:17Z and test labels 08:59:26–09:01:32Z. The zero persistence errors mean
those 40 holdout station inventories did not change at their matched outcomes; they are not
evidence of general accuracy across hours, days, stations or longer horizons.

The evaluator also registered the fit-free persistence model and wrote **430 forecasts**
(86 stations × 5 horizons). `app_station_persistence_forecasts` exposes the latest set with
source observation time, source age, and operating flags:

```sql
SELECT * FROM app_station_persistence_forecasts
ORDER BY station_id, horizon_minutes;
```

At genuine publication time 2026-09-29T10:20:00.233763Z, source ages ranged from 3,780 to
101,774 seconds. Consumers must display or enforce this freshness; persistence availability
does not make a stale source current. Continue genuine collection before interpreting these
baselines as model-selection evidence.

## Multi-horizon XGBoost forecasting

Migration 007 adds durable XGBoost training attempts, per-horizon coverage/evaluation
results, explicit baseline comparisons, bounded forecast fields, shortage-risk fields, and
`app_station_xgboost_forecasts`. Model artifacts live in the ignored `model-artifacts`
Docker volume and are never committed.

The production gate requires every 30/60/90/120/180-minute horizon to have at least 100
rows in each chronological 60/20/20 split, at least 10 stations in each split, and at least
168 hours across the training origins. The gate is all-or-nothing: an individually eligible
horizon remains untrained if any requested horizon is insufficient. Fixed XGBoost parameters,
feature order, training station vocabulary, exact package version, split policy, residual
scales, metrics, dataset ID, and model UUID are written to the versioned manifest.

Apply the migration, build the CPU-only Intel Mac-compatible image, and assess/train the
latest successful feature dataset with:

```sh
docker compose --profile database run --rm migrate
docker compose --profile features build xgboost-train
docker compose --profile features run --rm xgboost-train \
  python -m metrobike_intelligence.ml.xgboost_forecasting train \
  --dataset-id 8738eb36-64fc-568a-9831-29bfb46a1d1a
```

The container uses XGBoost's official CPU-only Python distribution to avoid shipping an
unused NVIDIA runtime. It is limited to 2 CPUs and 2 GB; see the
[official XGBoost installation guide](https://xgboost.readthedocs.io/en/latest/install.html).
When a complete model exists, build a current feature dataset and publish forecasts with:

```sh
docker compose --profile features run --rm xgboost-train \
  python -m metrobike_intelligence.ml.xgboost_forecasting infer \
  --dataset-id DATASET_UUID --model-version-id MODEL_UUID
```

Inference rejects a feature dataset more than 180 seconds old by default. Bike and dock
predictions are clipped to nonnegative currently usable capacity, and if their sum exceeds
that capacity they are proportionally reconciled. The displayed 95% residual-scale ranges
use validation RMSE and are diagnostics, not calibrated prediction intervals.

Shortage risk estimates the chance of available bikes or docks being at most one. It applies
a Gaussian CDF to the bounded point prediction using that horizon/target's validation RMSE
and a 0.5 continuity correction. It is explicitly an uncalibrated model-based estimate, not
an observed probability; future calibration must be validated against broader holdout data.

Genuine run `aa7767cb-6855-572f-90a9-310f8ffde2e1` was correctly marked
`insufficient_data`. The 30-minute horizon had 99 labels split 59/19/21, below the 100 rows
required in each partition. Horizons 60/90/120/180 had zero labels. No XGBoost artifact,
model version, inference output, MAE, or RMSE was created. Its same-dataset baseline
comparison records the narrow 30-minute persistence result (validation/test bike and dock
MAE/RMSE all 0.0000) and the four longer horizons as insufficient. This is a blocker, not
evidence that XGBoost underperforms or matches persistence.

## Location-aware station recommendations

`GET /recommendations` accepts `latitude`, `longitude`, and `mode=pickup|return`, with an
optional `max_distance_meters` up to 10 km and timezone-aware `requested_at`. It returns up
to three eligible stations, their estimated walk and arrival time, predicted bikes or docks,
the forecast source and horizon, source age, shortage/full-station risk, score, and readable
ranking explanations. The default route radius is 2 km.

The walking estimate uses straight-line distance × 1.2 at 1.4 m/s; it is not a street-route
guarantee. Recommendations require fresh (at most 180 seconds old), operational inventory
and two observations. They reject closed/non-serving stations, predicted empty pickup or
full return locations, stale records, unsupported arrivals beyond 180 minutes, and stations
outside the radius. The nearest forecast horizon is used only within 15 minutes of arrival.
Fresh XGBoost output tied to the exact source observation takes priority. Since Milestone 14
correctly produced no genuine model, current service output is explicitly
`persistence_baseline`; its shortage/full risk is an uncalibrated inventory-margin heuristic.

Run the API against PostgreSQL:

```sh
uvicorn metrobike_intelligence.api.main:app --reload
curl 'http://127.0.0.1:8000/recommendations?latitude=30.2672&longitude=-97.7431&mode=pickup'
```

Validate the ranking directly against the current public feed without writing observations:

```sh
python -m metrobike_intelligence.recommendations \
  --live-gbfs --latitude 30.2672 --longitude -97.7431 \
  --mode pickup --minimum-observations 1
```

The one-observation override is restricted to this live inspection command. It makes the
validation truthful while the normal database/API path retains the two-observation gate.

## FastAPI backend

Start the database-backed API through its optional profile:

```sh
docker compose --profile api up -d --build api
docker compose --profile api ps api
docker compose logs --tail=50 --no-color api
```

Inside Docker the application uses `postgres:5432`; host clients use
`http://localhost:${API_PORT:-8000}`. The service has a 512 MB / 0.5 CPU local limit,
`restart: unless-stopped`, and a health check that performs a real PostgreSQL query. Stop it
without removing PostgreSQL data with `docker compose stop api`. Never use `down -v` for a
routine stop.

The generated interactive documentation is at `/docs`, ReDoc is at `/redoc`, and the raw
contract is at `/openapi.json`. Available endpoints are:

| Endpoint | Durable source and behavior |
| --- | --- |
| `GET /health` | PostgreSQL connectivity, observation count, latest source time and freshness |
| `GET /stations` | Paginated metadata plus latest observed inventory; optional `operational_only` |
| `GET /stations/{station_id}` | Metadata, current observation, freshness and observation coverage |
| `GET /stations/{station_id}/observations` | Paginated observed history with timezone-aware `from`/`to` filters |
| `GET /forecasts` | Latest forecast per station/horizon/source with lineage, bounds, risk and staleness |
| `GET /recommendations` | Top-three arrival-aware pickup or return recommendations from Milestone 15 |
| `GET /models/metrics` | Latest recorded baseline and XGBoost horizon evidence, including insufficiency |
| `GET /pipelines/status` | Latest durable pipeline, feature, evaluation, training and persistence state |
| `GET /monitoring` | Read-only collector, Kafka, Spark, PostgreSQL, model and measured API-latency state |

Examples:

```sh
curl 'http://localhost:8000/stations?limit=20'
curl 'http://localhost:8000/stations/108/observations?limit=50'
curl 'http://localhost:8000/forecasts?station_id=108&forecast_source=persistence_baseline'
curl 'http://localhost:8000/recommendations?latitude=30.2672&longitude=-97.7431&mode=pickup'
curl 'http://localhost:8000/models/metrics'
curl 'http://localhost:8000/pipelines/status'
curl 'http://localhost:8000/monitoring'
```

Missing station IDs return 404, invalid parameters return 422, and unavailable PostgreSQL
returns a sanitized 503. Metadata-only stations and stations without forecasts return typed
empty/nullable fields. Stale inventory remains visible as stale and produces no recommendation;
the API never replaces missing facts with fake inventory, forecasts or metrics.

## Streamlit consumer dashboard

Start the PostgreSQL-backed API and dashboard together through their optional profiles:

```sh
docker compose --profile api --profile dashboard up -d --build api dashboard
docker compose --profile api --profile dashboard ps api dashboard
docker compose logs --tail=50 --no-color dashboard
```

Open `http://localhost:${STREAMLIT_SERVER_PORT:-8501}`. Inside Compose, Streamlit calls
FastAPI at `http://api:8000`; it never connects directly to PostgreSQL. The dashboard uses
actual API station coordinates on an Austin map centered near UT Austin. Pickup and return
modes, preset or custom starting coordinates, and 30/60/90/120/180-minute selectors drive
the displayed inventory and station colors.

Markers and station details keep observed bikes/docks separate from the selected-horizon
estimate. Estimate labels are exactly `XGBoost`, `Baseline`, or `Observed only`; missing
model output is never relabeled. Arrival-aware recommendations show at most three eligible
stations with estimated distance, walking minutes, arrival inventory, risk and ranking
explanations. Closed, stale, unavailable, unsupported and empty result states remain visible.
The current genuine database is stale, so the verified render correctly shows stations for
context while suppressing unsafe recommendations.

![Genuine Milestone 17 dashboard render](docs/images/milestone-17-dashboard.png)

The dashboard container is limited to 1 CPU and 1 GB, restarts unless stopped, and exposes
`/_stcore/health`. Stop only the presentation services without deleting data using:

```sh
docker compose stop dashboard api
```

## Pipeline and forecast monitoring

Choose **Pipeline monitoring** in the Streamlit sidebar or query `GET /monitoring`. The
view reports genuine collector station/cycle/observation counts, the last collection time,
durable quarantine counters, Kafka topic watermarks, Spark checkpoint and Parquet activity,
PostgreSQL write/source lag, registered model evidence, actual stored evaluation metrics,
and process-local API latency. It never inserts placeholder operational values.

Every component carries one explicit state: `available`, `unavailable`, `stale`, or
`insufficient_history`. Kafka totals are retained messages inferred from current low/high
partition watermarks, not an all-time business counter. Spark state is inferred from the
durable checkpoint/archive volume; a stale checkpoint says processing is inactive or lagging,
not why. API latency is a bounded 2,000-request in-memory window and resets when the API
process restarts. PostgreSQL and model metrics remain durable.

The API mounts the collector and Spark named volumes read-only. Monitoring therefore does
not write to, restart, or otherwise coordinate the collector. Useful commands are:

```sh
curl -s http://localhost:8000/monitoring | python -m json.tool
docker compose --profile api --profile dashboard ps api dashboard
docker compose logs --tail=50 --no-color api dashboard
```

## Comprehensive integration verification

The Milestone 19 run exercises the real local chain from Austin GBFS through the collector,
Kafka, Spark, PostgreSQL, leak-free features, baselines, FastAPI and Streamlit. It also has
isolated coverage for invalid records, source failures, stale data, duplicate/replay,
checkpoint recovery, leakage prevention, recommendation edge cases and API errors.

Run the read-only HTTP and live-GBFS benchmark after starting the API and dashboard:

```sh
docker compose exec -T api python -m metrobike_intelligence.benchmark \
  --api-url http://localhost:8000 --dashboard-url http://dashboard:8501 --samples 20
```

See [docs/INTEGRATION_TESTING.md](docs/INTEGRATION_TESTING.md) for the exact tested
environment, command sequence, genuine event lineage, row counts, baseline metrics, latency
measurements and explicit remaining limitations. Results are local observations, not SLOs;
Spark remains an on-demand bounded job and XGBoost remains untrained until 168 hours of
genuine training-origin history exists.

## Session convention

Every future session begins by reading `PROJECT_STATUS.md`. A session completes exactly
one meaningful milestone, runs relevant tests, reviews the diff, commits the scoped work
(including the updated status), pushes it to `origin`, verifies the push, and stops.

See [ARCHITECTURE.md](ARCHITECTURE.md) for system boundaries and
[DECISIONS.md](DECISIONS.md) for initial technical choices.
