# Architecture

## Target data flow

1. A Python collector polls Austin MetroBike's public GBFS discovery endpoint, follows
   the advertised feeds, and emits normalized timestamped station events.
2. Kafka receives events on versioned topics, separating collection from downstream work.
3. PySpark consumes events, applies schema and quality checks, calculates derived metrics,
   and writes curated records to PostgreSQL and append-only Parquet history.
4. XGBoost training uses curated historical features. Registered model artifacts remain
   outside Git and inference writes forecast records back to the serving store.
5. FastAPI exposes validated read endpoints for station state and forecasts.
6. Streamlit uses those API endpoints for maps, availability views, and operational trends.

## GBFS source integration

The collector starts at `https://austin.publicbikesystem.net/customer/gbfs/v3.0/gbfs.json`
and uses its advertised `station_information` and `station_status` URLs rather than
embedding either URL in application logic. The live source was verified on 2026-09-29 as
GBFS 3.0; its discovery and station feeds advertise a 30-second TTL. `AustinGBFSClient`
returns a `StationSnapshot` with `poll_after_seconds` equal to the most restrictive
published TTL, which is the lower bound for a future scheduler's collection cadence.

## Persistent collection

`StationAvailabilityCollector` runs independently of the future streaming stack. Each
cycle stores the original discovery, station-information, and station-status JSON as a raw
snapshot, then stores normalized station metadata and availability observations in SQLite.
An observation includes station ID, source reported/status timestamps, ingestion timestamp,
bike and dock counts, disabled counts, and installed/renting/returning flags. Raw status
feed timestamps and station reported timestamps are unique keys, so rerunning a collector
after a restart does not duplicate source observations. SQLite WAL mode and the
Docker-managed Compose `collector-data` volume preserve history across process and
container restarts. The collector is an optional profile with `restart: unless-stopped`
and an in-container health check that verifies database integrity and recent ingestion.
Only one collector may own the database. In particular, the live WAL database is not
bind-mounted across Docker Desktop's macOS VM boundary; offline backups or exports are used
for host inspection.

## PostgreSQL serving schema

PostgreSQL is the normalized relational store for stations, raw availability snapshots,
station availability, historical trips, pipeline runs, quality metrics, model versions,
and forecasts. Versioned SQL migrations create the schema and indexes. Containerized
workers use the Compose DNS name `postgres`; host-only import tooling may use `localhost`
through the published port. The SQLite import command is idempotent and reads the existing
collector database without modifying it.

## Validation and quarantine

The collector validates each normalized snapshot before writing accepted observations.
It uses GBFS semantics: IDs must be present, coordinates must be geographical coordinates,
feed freshness is measured against the publisher's TTL, station status timestamps cannot be
newer than their feed, inventory cannot be negative or exceed station capacity, and an
uninstalled station cannot advertise renting or returning. Invalid records, including
station-time duplicates, enter a durable quarantine table with machine-readable codes and
human-readable details. Per-snapshot counters are stored separately, so monitoring can
distinguish accepted, rejected, and rejection-category counts without replaying raw feeds.

## Kafka network topology

Kafka runs as a single-node KRaft broker in the optional `streaming` Compose profile. On
the Compose network `austin-metrobike-intelligence_default`, containers resolve the broker
as `kafka:29092` through the INTERNAL listener. Host processes use the published EXTERNAL
listener at `localhost:9092`. The controller listener is private at `kafka:29093`.
`metrobike.station-observations` has three partitions and `metrobike.invalid-events` has
one; both use replication factor one for local development. Kafka data resides in its own
named volume, so stopping the broker cannot alter the SQLite collector or PostgreSQL data.

## Station observation producer

Accepted station observations enter SQLite and `kafka_outbox` atomically before any broker
request. A single idempotent Kafka producer per collector process drains pending rows after
local persistence, uses `station_id` as the partition key, and records delivery success or
the latest failure. Event IDs are deterministic UUIDs of station ID plus GBFS
`last_reported`; payload schema `1.0` includes source, ingestion, inventory, and operating
status fields. Kafka downtime therefore delays streaming without losing durable collection.

## Structured Streaming processing

Milestone 8 adds a separate Spark 3.5.3 Structured Streaming service consuming the v1
Kafka observation contract. Two independent checkpointed Parquet sinks retain accepted
events and quarantined payloads/errors with Kafka provenance. Event time is GBFS
`source_reported_at`; a ten-minute watermark bounds deduplication state by `event_id`.
Late events may be dropped by Spark and reported in progress metrics. The independent
collector remains the durable raw history. Sink output and checkpoints live together in
the `spark-state` Docker volume and must be preserved across restarts.

## Fault-tolerant serving persistence

The accepted Parquet archive is a durable handoff to a second Structured Streaming query.
Its independent file-source checkpoint feeds PostgreSQL `foreachBatch` transactions.
Observation upserts use station/source-time uniqueness plus unique event UUIDs; atomic
receipts retain Kafka provenance. PostgreSQL failures stop this writer without discarding
Parquet history or advancing the failed batch checkpoint. Recovery replays safely even
if the database committed just before the process failed. Cross-store visibility is
eventually consistent, not an atomic end-to-end exactly-once transaction.

Migration 002 preserves all existing rows and permits genuinely unavailable station
metadata/raw snapshot references to be NULL for v1 Kafka observations. It never invents
metadata. The original collector remains the source of full raw GBFS documents.

## Historical trip ingestion

The City of Austin Socrata resource `tyfh-5r8s` is a separate historical fact source.
`storage.trips` reads numeric trip IDs with keyset pagination and commits each page plus its
high-water mark transactionally to PostgreSQL. Unique source trip IDs make range replay
idempotent. Full source JSON, dataset identity/update time, original kiosk IDs/names and
pipeline audit records preserve provenance; invalid rows have a durable rejection table.

Source checkout timestamps are timezone-free Austin civil times and are converted through
`America/Chicago` to UTC. Historical kiosk IDs do not share the current GBFS ID namespace.
The matcher accepts exact IDs or unique normalized exact names only and records its method;
all other references remain unmatched rather than generating stations or speculative aliases.
Dataset-level update metadata cannot reveal arbitrary older-row changes, so scheduled range
or full reconciliation complements the forward trip-ID cursor.

Historical trips contain starts, ends, durations, bikes and pass categories. They do not
contain station inventory at trip time and never become availability training labels.

## Analytics serving layer

Versioned SQL views form the analytics contract over normalized PostgreSQL facts. Inventory
views carry `measure_type = 'observed_inventory'`; trip views carry
`measure_type = 'derived_trip_activity'`. The current-state model exposes freshness and
operational status independently from physical empty/full state. History retains event
boundaries and explicitly labels long intervals `unobserved_or_unchanged` instead of
forward-filling them. Hourly and constraint views use Austin civil time and publish their
sample denominators so sparse evidence remains visible.

Trip kiosk trends retain every original kiosk identity. Station utilization indicators use
only conservative historical-to-current station links. They remain separate from inventory
models because the current genuine trip and inventory time ranges do not overlap. Covering
and partial indexes support latest-state, station-time, and matched end-station access paths;
the PostgreSQL planner remains free to scan small local tables.

## Forecasting feature layer

Versioned PostgreSQL feature datasets are materialized at an explicit UTC `as_of` cutoff.
The dataset identity combines the feature version, cutoff, label tolerance and maximum
eligible source timestamp, so an identical rebuild replaces rather than duplicates rows.
Each origin records both the GBFS event time and its ingestion-based forecast creation time.
All current, lagged, rolling, rate and trip-derived predictors are restricted to information
ingested by that creation time. Current observed inventory supplies capacity; later station
metadata is not joined into retrospective features.

Supervision uses nearest genuine future inventory observations at 30, 60, 90, 120 and
180 minutes within an explicit tolerance. It never interpolates, forward-fills, or converts
trips into inventory. Labels outside tolerance are unavailable. Capacity changes, closures,
and non-operational endpoints are recorded and excluded through per-horizon trainability
flags. Irregular collection remains explicit through label timing errors, gap durations and
rolling sample counts. The stored feature table is a reproducible training boundary, while
genuine coverage metrics decide whether a horizon has enough evidence to train.

## Baseline evaluation and serving

Baseline evaluation consumes one immutable feature dataset and sorts each horizon's usable
origins chronologically into 60/20/20 train, validation and test partitions. Persistence and
recent 60-minute rolling averages are fit-free. The historical same-hour lookup is built only
from training-partition current observations and is frozen for validation and test. A fixed
minimum sample policy prevents sparse prediction subsets from producing reported MAE/RMSE;
insufficient horizons retain counts, windows and reasons with NULL scores.

Evaluation metadata and bike/dock metrics live in normalized PostgreSQL tables. The
persistence publisher registers a built-in model version and writes all five requested
horizons to the existing forecasts table from each station's latest available observation.
The `app_station_persistence_forecasts` view selects the newest publication and carries its
source observation timestamp, age and operating flags. It exposes a usable fallback without
concealing stale inputs or implying that a learned model exists.

## XGBoost training and inference

The learned pipeline consumes only materialized `station_forecast_features`. It globally
orders each horizon by forecast origin and uses the same unshuffled 60/20/20 boundary as the
baselines. Fixed hyperparameters use training rows for fitting, validation rows for early
stopping, and test rows only for final reporting. Production boosters are then refit on
train plus validation with the selected tree count. Station identity is a training-only
one-hot vocabulary; unseen stations retain the numeric feature vector with an all-zero
station identity rather than leaking holdout membership into training.

Production training is all-or-nothing across 30/60/90/120/180 minutes. Each split must have
100 rows and 10 stations, and training origins must span 168 hours. Insufficient runs and
same-dataset persistence comparisons are durable facts, but they do not create a
`model_versions` row or artifact. Successful runs create ten native XGBoost boosters (bike
and dock for every horizon), an immutable manifest, one registered model version, and
per-horizon validation/test MAE and RMSE. Artifacts live outside Git in a named volume.

Inference requires a recently built feature dataset and a registered artifact identity.
Predictions are nonnegative and jointly bounded by current usable capacity (observed
capacity minus current disabled bikes/docks). Residual-scale bounds use validation RMSE.
Bike and dock shortage risk is the Gaussian residual-model estimate of inventory being at
most one, with a continuity correction. It is bounded to [0,1] and explicitly uncalibrated;
the serving view exposes its threshold, model version, source time, and source age.

## Location-aware recommendation layer

FastAPI exposes a read-only recommendation service over the latest PostgreSQL station
observation and versioned forecasts. It estimates a walking route as great-circle distance
times 1.2 at 1.4 metres/second, then matches the resulting arrival time to a supported
30/60/90/120/180-minute forecast within 15 minutes. A fresh XGBoost forecast for the exact
source observation is preferred. Until a genuine model exists, or when that forecast is
stale or mismatched, the response explicitly labels its estimate as a persistence baseline.

Pickup ranking considers predicted bikes and bike-shortage risk; return ranking considers
predicted docks and full-station risk. The deterministic score weights distance 49%, risk
26%, inventory margin 18% and source freshness 7%. Non-operational stations, inventory older than
180 seconds, stations with fewer than two recorded observations, predicted zero inventory,
walks beyond the search radius, and arrivals beyond 180 minutes are excluded with counted
reasons. The response contains at most three stations and explains distance, forecast
source, risk method and freshness for every ranking. The approximation is not turn-by-turn
routing and the persistence risk is an uncalibrated margin heuristic.

## FastAPI serving boundary

The read-only FastAPI service runs in its own resource-limited Compose container and reaches
PostgreSQL at the internal service address `postgres:5432`; host-facing clients use port
8000. Each request opens and closes a database connection. Connection failures and query
failures return sanitized 503 responses rather than exposing connection strings or database
details. The container health check calls `/health`, which verifies a real query and reports
observation freshness separately from database availability.

Pydantic response models are the serving contract and generate the OpenAPI schema. Station
list/detail endpoints left-join current observations so metadata-only stations remain visible
with `unavailable` freshness instead of invented inventory. Historical observations expose
stored change events and coverage labels without filling gaps. Forecasts expose the newest
row per station, horizon and source, along with model identity, source observation lineage,
input age, forecast age, bounds, risks and a conservative stale flag. Model metrics preserve
NULL scores for insufficient evaluations. Pipeline status combines recorded run tables with
the latest durable observation count; it is reporting persisted state, not probing every
external process.

## Consumer dashboard boundary

Streamlit is a separate resource-limited Compose service and consumes only the public
FastAPI contract at the internal DNS address `api:8000`. It has no database credentials and
does not bypass API validation, freshness, forecast-lineage or recommendation rules. Host
users reach it on port 8501 by default. Both presentation services restart independently;
PostgreSQL and the collector retain their own persistent lifecycles.

The map uses genuine station latitude/longitude and a fixed UT Austin-centered initial view.
An arbitrary map double-click can set the pin-shaped starting point; default double-click
zoom is disabled, while preset and custom-coordinate inputs remain optional. Recommendations
are not requested or displayed until a start exists.
Deterministic view models join the selected supported forecast horizon to station facts,
prefer a fresh XGBoost row over a fresh persistence row, and ignore stale forecast rows. When
no fresh forecast is available, marker inventory and color fall back to the latest observed
bikes/docks with an explicit observed label; stale observations remain grey.
Observed bikes/docks are never overwritten in station details. Green/amber/red encode the
selected pickup-bike or return-dock estimate; stale, unavailable or non-operational stations
are grey regardless of inventory. The starting point is blue.

Recommendations remain arrival-time calculations from the API rather than the map's manual
horizon. They show distance, estimated walk, predicted arrival inventory, risk, source and
plain-language explanations for at most three stations. The UI renders typed empty, loading,
API-error and stale states without substituting fixtures or client-side guesses. A short
cache reduces duplicate API calls, while an explicit refresh clears it.

## Operations monitoring boundary

`GET /monitoring` combines durable facts with bounded read-only probes; it does not pretend
to be an orchestrator. FastAPI reads the collector SQLite and Spark state volumes through
read-only mounts, queries PostgreSQL through the existing service connection, and asks Kafka
for topic metadata and partition watermarks without joining a consumer group or committing
offsets. The collector remains independently writable and restartable.

Collector freshness comes from its durable last ingestion time and reports persisted cycle,
station, observation, quarantine and outbox counts. Kafka reports broker reachability and
currently retained topic messages. Spark health is checkpoint activity plus Parquet/archive
and PostgreSQL-receipt evidence; it cannot prove a driver process is running. PostgreSQL
freshness compares its newest source event with wall clock and the collector's newest source
event. These distinct clocks make a healthy collector and stale serving database visible at
the same time instead of collapsing the system into a misleading binary status.

Model state comes only from registered versions and recorded training runs. A failed
all-horizon data gate is `insufficient_history`, with NULL scores preserved in the metrics
table. API middleware measures completed requests into a bounded process-local window and
adds a `Server-Timing` response header; the window resets on process restart. The Streamlit
monitoring view renders all four states and consumes only FastAPI, just like the ride planner.

## Integration verification and recovery

End-to-end verification follows the same durable boundaries as production data. A genuine
collector event is traceable by deterministic event ID from the SQLite outbox through a
Kafka topic/partition/offset, accepted Parquet, a streaming receipt and PostgreSQL serving
row. Structured Streaming checkpoints determine restart position. PostgreSQL uniqueness on
event ID and Kafka coordinates makes a replay idempotent even when a process fails after its
database commit but before Spark commits its checkpoint.

Collector delivery remains decoupled from Kafka availability. Delivery failure leaves the
outbox row pending; a producer-wide flush timeout also replaces the managed producer so an
ordinary broker/container replacement does not strand a client on obsolete metadata. This
is at-least-once delivery plus idempotent persistence, not exactly-once end to end.

Live benchmarks are read-only and cover GBFS normalization, every FastAPI boundary used by
Streamlit and Streamlit health. Invalid records, source downtime, stale states and deliberate
crash/replay are exercised only in isolated fixtures or disposable database schemas. The
complete matrix, environment, commands, genuine counts and one-run timings are in
`docs/INTEGRATION_TESTING.md`.

## Repository layout

```
src/metrobike_intelligence/
  collector/   GBFS ingestion
  streaming/   Kafka producers and Spark jobs
  storage/     database and Parquet adapters
  ml/          features, training, inference
  api/         FastAPI application
  dashboard/   Streamlit application
tests/         automated tests
```

## Operational boundaries

The raw upstream response is not a source of truth until it passes validation. Kafka is
the event transport, PostgreSQL is the query-serving store, and Parquet is the compact
analytical archive. Secrets belong only in environment variables or deployment secret
stores. Collected data, model artifacts, and stateful container volumes are excluded from
Git.

## Local development

`docker-compose.yml` can run the complete local topology through explicit profiles.
PostgreSQL, the collector, Kafka, Spark state/Parquet, Maven dependencies and model artifacts
use separate named volumes. The collector, broker, API and dashboard use
`restart: unless-stopped`; ordinary container or Docker Desktop restarts preserve every
volume. PostgreSQL is intentionally started explicitly and retains its named volume. Routine
operations must never use `docker compose down -v`.

Containers use Compose DNS names (`postgres:5432`, `kafka:29092`, and `api:8000`);
host tools use the published localhost ports. The local KRaft broker has replication factor
one. Spark transformation and PostgreSQL persistence run as separate continuously supervised
Compose services with 30-second triggers, durable checkpoints, and
`restart: unless-stopped`. This remains a reproducible single-machine development
deployment rather than a high-availability production topology.

GitHub Actions exercises Python 3.12 with an ephemeral PostgreSQL 16 service. It runs the
complete test suite, Ruff, bytecode compilation, all-profile Compose validation, and tracked
file checks for secrets, environment files, generated data/model artifacts and files over
5 MiB. Live GBFS, Kafka, Spark, and browser checks remain explicit local verification steps
so CI does not mutate the public source or claim unavailable external guarantees.
