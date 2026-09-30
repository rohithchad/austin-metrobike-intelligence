# Initial Architecture Decisions

## ADR-001: GBFS is the upstream contract

**Decision:** discover Austin MetroBike feeds through the operator's GBFS discovery
document rather than hard-coding individual feed URLs.

**Why:** the discovery document is the canonical integration point and permits feed URL
changes without code changes.

## ADR-002: Kafka separates ingestion and processing

**Decision:** publish normalized collection events to Kafka before processing.

**Why:** it provides replayability, resilience to temporary downstream failures, and an
explicit contract between collection and transformation.

## ADR-003: PostgreSQL plus Parquet

**Decision:** use PostgreSQL for serving curated operational queries and Parquet for
historical, columnar analytics.

**Why:** each storage format is optimized for its workload without forcing dashboard
queries to scan raw history.

## ADR-004: XGBoost for initial forecasting

**Decision:** begin availability forecasting with XGBoost and time-aware feature sets.

**Why:** it is performant, interpretable enough for an initial system, and robust for
tabular features. Model files are runtime artifacts, never source-controlled assets.

## ADR-005: Docker Compose is local infrastructure only

**Decision:** Docker Compose supplies local Kafka and PostgreSQL with single-node,
multi-platform images.

**Why:** this works well on an Intel Mac and keeps the early development loop simple.

## ADR-006: Normalize against the live GBFS 3.0 schema

**Decision:** parse the live Austin feed's documented-at-runtime structure into typed
dataclasses and retain the published TTL alongside every snapshot.

**Why:** Austin's current GBFS 3.0 feeds use RFC 3339 timestamps, multilingual name
arrays, boolean operating flags, vehicle dock capacities, and vehicle-type counts. The
client discovers URLs every retrieval, bounds requests with timeouts/retries/backoff, and
requires future collectors to honor the source cadence.

## ADR-007: SQLite is the Milestone 3 collector store

**Decision:** use a local SQLite database with WAL mode for standalone collection before
introducing Kafka, Spark, or PostgreSQL processing.

**Why:** it lets real observations accumulate immediately with low operational overhead.
The store keeps lossless source documents and queryable normalized rows, deduplicates on
source timestamps, and is mounted in a persistent Docker volume for the long-running
collector.

## ADR-008: PostgreSQL uses versioned SQL migrations

**Decision:** PostgreSQL is initialized through ordered SQL files tracked in
`migrations/`, with a `schema_migrations` ledger and an explicit SQLite importer.

**Why:** the schema needs relational constraints and indexes for operational queries,
historical analysis, pipeline auditability, model registration, and forecasts. Applying
migrations is repeatable, and importing existing SQLite history is idempotent and leaves
the original genuine collector database unchanged.

## ADR-009: Quarantine invalid GBFS records without stopping collection

**Decision:** validate every normalized GBFS record before persistence, store invalid or
duplicate records in SQLite quarantine storage, and record per-snapshot quality counters.

**Why:** one malformed station event must not prevent genuine healthy stations from building
the historical training set. The raw feed remains available for investigation, while issue
details and aggregate counts support later monitoring and remediation.

## ADR-010: Single-node KRaft Kafka with dual listeners

**Decision:** run the official Apache Kafka 3.9 image in KRaft mode with an internal
`kafka:29092` listener, an external `localhost:9092` listener, and persistent named storage.

**Why:** separate advertised listeners give host and container clients addresses they can
actually resolve. A streaming-only Compose profile, bounded heap/CPU/memory, idempotent
topic initialization, and a dedicated volume keep Intel Mac development practical and
independent from ongoing collection and PostgreSQL services.

## ADR-011: Transactional outbox before Kafka delivery

**Decision:** enqueue each new accepted observation in SQLite in the same transaction as
the observation, then publish it with one idempotent Kafka producer per collector process.

**Why:** Kafka availability must not determine whether genuine observations are retained.
Stable event IDs, station keys, acknowledgements, delivery callbacks, and retained failed
outbox rows make retries safe while keeping the original independent collector path intact.

## ADR-012: Pinned Docker Spark runtime and checkpointed file sinks

Use Spark 3.5.3 with its matching Scala 2.12 Kafka connector, local[2], 1 GB heap and
2 GB container memory. Docker supplies the Java/Python runtime on Intel macOS. Remove
unbounded host PySpark installation from the pipeline extra to avoid runtime/connector drift.
Use native Parquet streaming sinks for recoverable microbatch commits. Route invalid
events before watermarking; retain source payload and Kafka offsets. A ten-minute source
event-time watermark bounds retry deduplication state; it is an explicit local lateness
policy, not permanent event uniqueness or a GBFS freshness rule. Preserve both checkpoints
and output files, and run one owner of those checkpoints. Source data loss fails loudly.

Connector reference: https://spark.apache.org/docs/3.5.6/structured-streaming-kafka-integration.html
(same 3.5 connector family; the deployed artifact and runtime are both pinned to 3.5.3).

## ADR-013: Parquet-first handoff and transactional idempotent PostgreSQL projection

Keep the tested native Parquet sink and checkpoints unchanged. Tail committed accepted
files with a separate checkpointed query and one PostgreSQL transaction per microbatch.
Database uniqueness, not a batch ID alone, handles replays across checkpoints. Preserve
first-written station/time values and raw provenance; record event receipts atomically.
Unknown metadata stays NULL rather than blocking new station IDs or fabricating data.
This favors recoverability and independent archive progress over simultaneous visibility.
Database errors fail the query and require restart; no failed batch is acknowledged.

Spark documents `foreachBatch` as at-least-once by default. We test the commit/checkpoint
failure window and claim idempotent logical persistence, not end-to-end exactly-once:
https://spark.apache.org/docs/3.5.6/structured-streaming-programming-guide.html#using-foreach-and-foreachbatch

## ADR-014: Keyset trip ingestion with conservative station matching

Use the official Socrata SODA resource API for incremental historical trips, ordered by
numeric `trip_id`, with PostgreSQL page/high-water transactions and unique-ID upserts.
Retain the raw row and dataset update time. Support explicit range replay because the source
has no row-level modification timestamp and may change historical rows.

Interpret Socrata floating checkout times in `America/Chicago` and store UTC while retaining
the source representation. Keep historical kiosk ID/name fields even when a current station
is linked. Match only an identical current ID or a unique case/whitespace-normalized name;
do not use fuzzy matching where renames, reuse and documented source inconsistencies can
produce false joins. Unmatched links are valid, visible outcomes. Store trips in PostgreSQL,
not the availability Parquet archive: completed journeys are not inventory snapshots and
cannot supply bike/dock labels.

## ADR-015: SQL views expose evidence and coverage, not imputed inventory

Build the first analytics layer as versioned PostgreSQL views over normalized facts. Label
inventory observations and trip-derived activity explicitly. Define empty/full from observed
available bike/dock counts, keep operational flags separate, and calculate Austin-local
hour patterns with visible denominators. Treat the 30-second GBFS TTL as a freshness input,
not proof of continuous observation.

Do not forward-fill inventory. The collector stores station change events and deduplicates
unchanged source timestamps, so a long interval is ambiguous between unchanged state and
missing collection. Publish that ambiguity as `unobserved_or_unchanged`. Rank constrained
hour buckets by observed samples only and require consumers to consider sample size.
Trip utilization counts use conservative station matches and never create inventory labels.
Add supporting indexes while allowing PostgreSQL to prefer scans for small local datasets.

## ADR-016: Point-in-time-correct features with observed future labels

Materialize versioned forecasting datasets in PostgreSQL at an explicit `as_of` cutoff.
Use each availability row's ingestion timestamp as `forecast_created_at`; predictors may
use only observations and trip facts already ingested by that instant. Derive capacity from
the origin observation rather than later station metadata. This makes late source events
and later historical backfills unable to alter an earlier feature vector.

Create 30/60/90/120/180-minute labels from the closest genuine future observation within
a configurable bounded tolerance, preserving its time and error. Do not interpolate sparse
inventory, forward-fill change events, or derive inventory from trips. Retain but mark
untrainable any horizon crossing a closure or capacity change. Record missing labels and
coverage honestly; implementation readiness is not evidence that current genuine history
is sufficient to fit a model.

## ADR-017: Chronological, support-gated baseline evaluation

Evaluate persistence, a two-or-more-observation 60-minute rolling mean, and a training-only
station/target-hour historical mean before fitting a learned model. Split usable origins
chronologically 60/20/20 without shuffling. Persistence and rolling predictors use only the
point-in-time feature row; freeze historical same-hour aggregates after the training split.
Compute validation and test MAE/RMSE separately for bikes and docks only when every split
and prediction subset reaches the declared minimum support.

Persist counts, origin and label windows, scores and explicit insufficiency reasons for all
five horizons. Publish persistence forecasts for application fallback even when evaluation
coverage is sparse, but expose source time, age and station operating flags. A zero error in
a narrow change-event sample is descriptive, not evidence of broad predictive performance.

## ADR-018: Keep the live collector SQLite database in a Docker-managed volume

Run one long-lived collector through the optional Compose profile and keep its WAL-mode
SQLite database in `collector-data`, with `restart: unless-stopped`. A health check performs
a read-only integrity check and requires a recent successful source snapshot. This keeps
collection independent of Kafka, Spark, and PostgreSQL while making ordinary Docker Desktop
and container restarts self-healing.

Do not bind-mount the active SQLite database between a Linux container and the macOS host.
The collector health audit observed B-tree corruption during that configuration, so host
inspection must use a consistent SQLite backup/export rather than concurrent access to the
live files. Run neither a host collector nor a second container against the same database.
Preserve recovery artifacts outside Git and never remove the named volume during routine
service operations.

## ADR-019: Gate and version native multi-horizon XGBoost as one model bundle

Train separate native XGBoost regressors for bikes and docks at each requested horizon,
using a shared point-in-time feature schema and training-only station vocabulary. Keep the
global chronological 60/20/20 split: training fits trees, validation controls early stopping,
and test is touched only for final MAE/RMSE. Refit production boosters on train plus
validation using the selected tree count, and version all ten boosters with one manifest and
one `model_versions` row.

Require every horizon to have at least 100 rows and 10 stations in every split plus a
seven-day training-origin span. If any horizon fails, register the complete coverage and
baseline comparison but create no model or artifact. This prevents a convenient 30-minute
slice from being mislabeled as a five-horizon production model.

Use the official CPU-only XGBoost wheel in the local Linux container, native `DMatrix`/train
APIs, `hist` trees, a fixed seed, one XGBoost thread and a 2-CPU/2-GB service limit. Model
artifacts remain in a named volume outside Git. Bound inference to current usable capacity.
Estimate bike/dock shortage as P(inventory <= 1) under a Gaussian validation-residual model;
publish it as an uncalibrated estimate with residual-scale ranges, not a guaranteed or
empirically calibrated probability.

## ADR-020: Rank only fresh, operational stations at estimated walking arrival

Calculate nearby distance locally with WGS84 great-circle distance, a documented 1.2 route
factor and 1.4 metres/second walking speed. This is deterministic, offline-capable and
adequate for first ranking, but it is explicitly an estimate rather than a street-routing
claim. Default to a 2 km estimated walking route and reject arrivals beyond the longest
supported forecast horizon.

Tie every served model forecast to the candidate's exact latest observation, require both
forecast and inventory freshness, and select the closest horizon only within 15 minutes.
Prefer a genuine XGBoost forecast when one exists; otherwise label current inventory held
constant to arrival as `persistence_baseline`. Never imply that this fallback is learned.
Use model-provided shortage risk only for XGBoost. Label the fallback's logistic inventory
margin as an uncalibrated heuristic.

For pickup require installed/renting state and positive predicted bikes; for return require
installed/returning state and positive predicted docks. Require two stored observations by
default so a one-off record is not presented as established coverage. Rank eligible stations
with fixed weights for distance (30%), risk (35%), inventory margin (25%) and freshness
(10%), then break ties by distance and stable station ID. Return the three highest scores
with the components stated in plain language and preserve exclusion counts for monitoring.

## ADR-021: Serve only durable facts through a typed, read-only API

Use FastAPI with strict Pydantic response models for the first application boundary. Keep
SQL in a read-only repository module and create one bounded request connection through a
dependency. Use the existing PostgreSQL analytics views and normalized run/model tables;
do not add an API cache or copy collector SQLite data into responses. Missing stations are
404, malformed parameters are 422, unavailable PostgreSQL is 503, and valid queries with no
forecasts or metrics return typed empty results rather than fabricated defaults.

Expose the newest stored forecast independently for each station, supported horizon and
source (`xgboost` or `persistence_baseline`). Mark it stale when either publication is over
180 seconds old, its linked source observation is missing, or the input was already over
180 seconds old when published. Preserve the model version, source observation, bounds and
risk fields. Recommendation serving continues to apply the stricter exact-observation and
inventory freshness rules from ADR-020.

Run the API as an optional Compose profile with a 512 MB / 0.5 CPU local limit,
`restart: unless-stopped`, a database-dependent health check and `postgres:5432` in its
container connection URL. Keep interactive OpenAPI documentation enabled at `/docs` and
the machine-readable contract at `/openapi.json`.

## ADR-022: Keep the consumer UI behind FastAPI with explicit estimate lineage

Run Streamlit as an optional, independently restartable Compose service with a 1 GB / 1 CPU
local limit. It calls `api:8000` on the Compose network and receives no PostgreSQL password.
This preserves one validated serving boundary and keeps browser presentation concerns out of
the repository layer. Cache reads briefly for responsiveness, but expose manual refresh and
retain source timestamps so caching cannot make old inventory appear current.

Center the first map view near UT Austin and plot only genuine API coordinates. Preserve
observed inventory beside, rather than replacing it with, selected-horizon estimates. Label
every estimate as XGBoost, persistence baseline or observed-only; never synthesize a learned
forecast when Milestone 14's model gate is unmet. Grey stale/unavailable/closed stations and
allow the recommendation API to suppress unsafe rankings. Map horizon selection and
arrival-time recommendation horizons are intentionally distinct and explained in the UI.

Use deterministic presentation transforms and an HTTP-client boundary for unit tests.
Capture genuine screenshots only from the running Compose application, retaining stale and
empty states when those are the true production records rather than staging fake data for a
more attractive image.

## ADR-023: Monitor through read-only evidence and explicit partial-health states

Expose one typed monitoring aggregate from FastAPI and render it as a second Streamlit view.
Mount the collector SQLite and Spark state volumes read-only into the API. Probe Kafka with
metadata/watermark calls that neither consume nor commit events. Keep the collector entirely
independent: monitoring must never become a prerequisite, leader election mechanism, or
write path for collection.

Represent `available`, `unavailable`, `stale`, and `insufficient_history` independently.
Use source and ingestion timestamps to reveal collector-to-PostgreSQL lag, durable quarantine
metrics for validation failures, checkpoint modification time for Spark activity, registered
model/training records for forecast readiness, and actual persisted evaluation rows for
metrics. Do not infer XGBoost availability from a baseline model or replace NULL scores.

Measure API latency inside the application and retain only a bounded 2,000-request,
process-local window with per-route counts, errors, mean, p95 and maximum. Add `Server-Timing`
to responses. This is honest lightweight local instrumentation, not a durable SLO system;
restart resets are explicit. Kafka watermark counts and Spark filesystem activity are also
diagnostic evidence rather than end-to-end delivery guarantees.

## ADR-024: Verify recovery at durable boundaries and report measured local evidence

Treat Milestone 19 as a layered integration test, not a single optimistic smoke request.
Exercise genuine GBFS, collector, Kafka, Spark, PostgreSQL, features, baselines, FastAPI and
Streamlit in sequence, while keeping malformed and outage fixtures confined to disposable
test state. Verify the hand-offs with source timestamps, event IDs, Kafka coordinates,
checkpoint progress and database uniqueness rather than inferring success from container
health alone.

Keep the collector independent and durable during testing. If a long-lived Kafka producer
times out after a broker replacement, purge that client and construct a new one on the next
cycle so DNS/metadata are resolved again; leave every undelivered outbox row pending until a
callback confirms delivery. This preserves at-least-once recovery and downstream event-ID
idempotence without claiming end-to-end exactly-once semantics.

Publish a reproducible, read-only HTTP benchmark that reports its sample count and measured
mean/p50/p95/maximum. Record one-run results with the precise local environment and preserve
unsupported states such as insufficient XGBoost history. These measurements diagnose the
current workstation stack; they are neither load-test capacity nor an SLO.

## ADR-025: Finish with reproducible local deployment and evidence-gated portfolio claims

Treat the supported deployment as explicit Docker Compose profiles on one developer machine,
not as a production or cloud claim. Start durable infrastructure and migrations before the
collector and presentation services. Preserve the six named volumes across ordinary
container and Docker Desktop restarts, and keep the genuine collector independently
restartable. A healthy container is necessary but not sufficient: final verification must
also inspect collector progress, Kafka protocol access, retained database counts, API
responses and the rendered Streamlit UI.

Run pull-request and main-branch CI against Python 3.12 and PostgreSQL 16. CI validates all
Compose profiles and the full deterministic test suite but does not contact the live GBFS
feed, start the resource-heavy Kafka/Spark path, or infer external availability. It also
rejects tracked secrets, local environment files, collected datasets, model artifacts and
oversized files. The CI database password is an ephemeral literal with no production value.

Keep the portfolio narrative evidence-gated. Baseline results, genuine row counts, recovery
behavior and measured local timings may be reported with dates and scope. Do not describe
the upstream trip dataset as fully ingested, the bounded Spark job as continuous, idempotent
at-least-once delivery as exactly once, or the implemented XGBoost pipeline as a trained
production model until genuine history passes the 168-hour gate.

## ADR-026: Keep the serving path fresh with supervised continuous Spark services

Run the Kafka-to-Parquet transformation and Parquet-to-PostgreSQL persistence jobs as
separate background Compose services using their existing 30-second processing-time
triggers. Give both `restart: unless-stopped`, retain their independent checkpoints in
`spark-state`, and start persistence only after PostgreSQL is healthy and the transformation
service has started. This replaces the Milestone 20 operational choice to leave Spark
bounded/on-demand; `--available-now` remains a maintenance and deterministic-test mode only.

The two services deliberately preserve the established at-least-once plus idempotent-sink
guarantee. Never run bounded copies concurrently with the continuous services because they
would contend for the same checkpoint directories. Continuous here means supervised while
Docker Desktop is available, not multi-node availability. Budget at least 7 GB to Docker
Desktop for Kafka, PostgreSQL, both Spark drivers, the collector, API, and dashboard.
