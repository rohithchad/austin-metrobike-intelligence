# Project Status

## Working agreement

At the beginning of every session, read this file and inspect Git state. Complete one
meaningful milestone only; run relevant tests; review status and diff; stage only scoped
source/documentation/configuration files; commit; push to `origin`; verify the push;
update this file in that same commit; then stop.

## Milestone 1 — Project foundation

**Status:** Complete

**Delivered:** Python package skeleton; dependency and test configuration; structured
logging; minimal FastAPI health endpoint; Dockerfile and local Docker Compose definitions;
Git exclusions and environment template; system architecture, decisions, and onboarding
documentation.

**Tests:** `python -m pip install -e ".[dev]"`, `python -m pytest` (1 passed), and
`python -m ruff check .` (passed) using Python 3.13. Docker Compose configuration was
also validated; Docker Desktop's daemon was unavailable in this session.

**Commit:** `5596d82f19650cf5cc1f6ac95010960a657b353f` (`chore: initialize project architecture and tooling`)

**Next step:** Milestone 2 is complete; begin Milestone 3 only after reviewing this file
and the repository state.

## Milestone 2 — Genuine Austin GBFS integration

**Status:** Complete

**Delivered:** `AustinGBFSClient` discovers the live GBFS 3.0 feeds at runtime, applies
timeouts plus retry/backoff to requests, provides actionable HTTP/schema errors, and
normalizes station information and station status into typed dataclasses. The returned
snapshot retains source timestamps and calculates `poll_after_seconds` from the published
TTLs, preventing future collectors from polling faster than the source permits.

**Live verification:** On 2026-09-29, the public discovery endpoint reported GBFS 3.0 and
a 30-second TTL, advertising `/station_information` and `/station_status`. The client
successfully retrieved and normalized 86 metadata and 86 status records.

**Tests:** `python -m pytest` (4 passed), `python -m ruff check .` (passed), and
`git diff --check` (passed), using Python 3.13. Fixtures are reduced examples of the live
schema inspected on 2026-09-29.

**Commit:** `519f8a1156dff3081a9adc79155626ce670eebb8` (`feat: integrate Austin GBFS data source`)

**Next step:** Milestone 3 may introduce the scheduled collection process and Kafka
publication; it must use `StationSnapshot.poll_after_seconds` for its cadence.

## Milestone 3 — Persistent genuine station-availability collector

**Status:** Complete

**Delivered:** A standalone TTL-aware collector with structured logging, graceful
SIGINT/SIGTERM shutdown, GBFS request retries/backoff, and SQLite WAL storage. It retains
raw discovery/information/status source documents, normalized station metadata, and
deduplicated station observations with IDs, source/ingestion timestamps, bike and dock
counts, disabled counts, and operating flags. The Compose `collector` profile mounts a
persistent `collector-data` volume and has no Kafka, Spark, or model dependency.

**Live verification:** A single bounded process ran two genuine GBFS polling cycles on
2026-09-29 and exited. The ignored `data/observations.sqlite3` contains **2 raw snapshots**
and **100 genuine normalized observations**: 86 from the initial cycle and 14 new station
reports in the subsequent source-TTL cycle. A process check confirmed no collector remains
running.

**Tests:** `python -m pytest` (5 passed), `python -m ruff check .` (passed),
`docker compose config --quiet` (passed), and `git diff --check` (passed), using Python
3.13. Live collection was verified with `--max-cycles 2`.

**Commit:** `9fcc8f8b83d08c509b67e49cfb884e4cf1c6e4f8` (`feat: collect genuine station availability snapshots`)

**Next step:** Milestone 4 may add the Kafka publication boundary. Preserve the collector's
raw and normalized records as the historical source for later processing and forecasting.

## Milestone 4 — PostgreSQL database architecture

**Status:** Complete

**Delivered:** Versioned PostgreSQL migrations with a migration ledger; persistent Compose
database volume; required secret environment configuration; and a normalized schema for
stations, raw availability snapshots, station availability, historical trips, pipeline
runs, quality metrics, model versions, and forecasts. The schema has primary/foreign keys,
uniqueness constraints, validation checks, timestamps, and query indexes. Containerized
migration code uses the Compose DNS name `postgres`, never `localhost`.

**Migration path:** The idempotent SQLite importer copied the existing genuine collector
database without modifying it: **2 raw snapshots** and **100 station observations** now
exist in PostgreSQL.

**Verification:** PostgreSQL connectivity and migration integration tests passed. Row
counts were **2:100** before and after an ordinary `docker compose restart postgres`,
confirming the `postgres-data` volume retained data. No volume was deleted.

**Tests:** `python -m pytest` with `POSTGRES_TEST_URL` (7 passed), `python -m ruff check .`
(passed), `docker compose config --quiet` (passed), and `git diff --check` (passed), using
Python 3.13.

**Commit:** `8adca6316add468ca78cbba21b5e45113c4739ba` (`feat: implement station database schema`)

**Next step:** Milestone 5 may introduce the Kafka publication boundary and should treat
PostgreSQL availability snapshots as a durable downstream serving store.

## Milestone 5 — Data validation and quality monitoring

**Status:** Complete

**Delivered:** GBFS-semantic station metadata and status validation; separation of accepted
records from durable quarantine records; useful machine-readable error codes and details;
and per-snapshot durable quality counters exposed through `SQLiteObservationStore`.
Validation covers identifiers, coordinates, source timestamps, negative inventory, capacity
consistency, status flags, duplicate station-time observations, missing identifiers, and
stale data based on the source's published TTL. A bad record does not stop valid records in
the same collection cycle from being stored.

**Live verification:** One genuine collection cycle on 2026-09-29 created a third raw
snapshot. It validated **86 metadata** and **86 status** records; **85** status observations
were newly stored and **1** was quarantined as a duplicate station/time observation. The
local genuine history now contains **3 raw snapshots** and **185 observations**.

**Tests:** `python -m pytest` with `POSTGRES_TEST_URL` (12 passed),
`python -m ruff check .` (passed), `docker compose config --quiet` (passed), and
`git diff --check` (passed), using Python 3.13. Tests cover valid, invalid,
missing-identifier, stale, duplicate, and mixed good/bad collector events.

**Commit:** `03a8a99f06a5aaa86b11ab864772e6236abf27af` (`feat: add station observation validation`)

**Next step:** Milestone 6 may introduce Kafka publication while preserving quality codes,
quarantine records, and counters as part of the event contract.

## Milestone 6 — Kafka streaming infrastructure

**Status:** Complete

**Delivered:** A real Apache Kafka 3.9 single-node KRaft broker in the optional `streaming`
Compose profile, using the official Intel Mac-compatible image. It has bounded local JVM,
CPU, and memory settings; health checks; internal/external/controller listeners; a dedicated
persistent volume; and idempotent creation of station-observation and invalid-event topics.

**Network:** Host clients use `localhost:9092`; containers on
`austin-metrobike-intelligence_default` use `kafka:29092`; the unpublished KRaft controller
uses `kafka:29093`. `metrobike.station-observations` has 3 partitions and
`metrobike.invalid-events` has 1, each with replication factor 1.

**Verification:** The broker reached healthy state, internal topic descriptions succeeded,
and a host-side Kafka metadata request through `localhost:9092` returned both topics. Both
topics survived an ordinary Kafka stop/start. After that restart, PostgreSQL still held
**100** station availability records and the independent SQLite collector still held
**185**, confirming service isolation and no historical-data deletion.

**Tests:** `python -m pytest` with PostgreSQL integration (14 passed),
`python -m ruff check .` (passed), `docker compose --profile streaming config --quiet`
(passed), Kafka health/topic checks (passed), and `git diff --check` (passed).

**Commit:** `70ca140e3653da5ff937bed2805aaeab78c943b3` (`feat: configure containerized streaming infrastructure`)

**Next step:** Milestone 7 may implement publishing accepted station observations and
quarantined events to the existing topics without coupling the independent collector's
durable storage to broker availability.

## Milestone 7 — Kafka producer

**Status:** Complete

**Delivered:** Versioned station-observation events with deterministic event IDs, stable
station keys, GBFS source timestamps, ingestion timestamps, bike/dock counts, and operating
flags. Newly accepted records enter a SQLite transactional outbox with the observation.
One idempotent producer per collector process uses retries, all-replica acknowledgements,
delivery callbacks, structured delivery logging, and durable failure details. Kafka failure
does not prevent local collection, and pending rows are retried by later cycles.

**Live verification:** One bounded genuine GBFS collection and producer process stored and
enqueued **85** new observations, then received successful Kafka delivery callbacks for all
**85**. A real console consumer read exactly **85 genuine messages** from
`metrobike.station-observations`. The outbox had **0 pending events** afterward, and the
local genuine history contained **270 observations**. No duplicate collector was running.

**Tests:** `python -m pytest` with PostgreSQL integration (17 passed),
`python -m ruff check .` (passed), Kafka/collector Compose configuration (passed), and
`git diff --check` (passed). Producer tests cover versioned payloads, station keys, stable
event identifiers, successful callbacks, failed delivery retention, and continued durable
collection during broker failure.

**Commit:** `d5d38fb74a9bf61b4b4a151e424ae9a2772fd130` (`feat: publish live observations to Kafka`)

**Next step:** Milestone 8 may consume station observation events for downstream processing;
it should use `event_id` for idempotence and treat schema version `1.0` as the contract.

## Milestone 8 — PySpark Structured Streaming

**Status:** Complete; implementation and local verification passed.

**Delivered:** Real Spark Kafka source; explicit v1 schema; UTC normalization; validation
and quarantined payloads/error codes; source event-time watermark and event-ID deduplication;
native checkpointed Parquet sinks; persistent output/checkpoint and connector-cache volumes.
Pinned Spark 3.5.3/Scala 2.12 connector, local[2], 1 GB driver heap, 2 GB container memory.
The tested runtime is Linux amd64 with Java 11, isolated from host Python/Java versions.

**Genuine verification:** Read the existing 85 collector-produced Kafka messages into
85 accepted Parquet rows and 0 quarantined rows. A new container resumed the same two
query IDs/checkpoints, read 0 new messages, and retained exactly 85/0 output rows.
No synthetic events were published to Kafka; test fixtures use temporary file streams.

**Tests:** Actual Spark parsing/normalization, missing and invalid fields, deduplication
across restarted queries, checkpoint resume, and lateness tests run via `tests/spark_checks.py`.
Host suite: 16 passed, 1 PostgreSQL integration test skipped without its URL.
Spark container tests exited successfully, including watermark late-event rejection.
Ruff, Compose configuration validation, and `git diff --check` passed.

**Commit:** `ef1275797eb80707d5e8014ae4fb6065303befc9` (`feat: process station events with Spark`)

**Next step:** Await the user's Milestone 9 scope. Preserve Spark checkpoints and outputs;
bounded validation jobs exited and no continuous Spark job was left running.

## Milestone 9 — Fault-tolerant streaming persistence

**Status:** Complete; implementation and local verification passed.

**Delivered:** A separate checkpointed Spark file-source query tails committed accepted
Parquet history into PostgreSQL. Whole-batch transactions, station/source-time uniqueness,
unique event IDs, and atomic event receipts make replays idempotent at the logical observation
level. Migration 002 preserves existing history and permits NULL metadata/raw-snapshot
references for information absent from Kafka v1. Fixed Docker migration discovery and added
a missing-migrations failure guard. Database failures propagate without acknowledging batches.

**Genuine verification:** One genuine API cycle fetched all three GBFS endpoints (HTTP 200),
stored 85 new observations and delivered all 85 to Kafka, leaving 0 pending. Spark history
grew from 85 to 170 accepted rows (0 quarantined). PostgreSQL persisted all 170 streaming
events alongside the original 100 imported observations: **270 observations, 170 receipts,
2 original raw snapshots**. SQLite retains **355 genuine observations**.

Traced event `002a0272-3a4c-5aa9-bcd6-c1a5c194cd47`, station `101`, reported
`2026-09-29T09:15:16.563+00:00`, bikes available `0`, from collector outbox to PostgreSQL
with matching fields and Kafka partition 2/offset 17. Replayed the unchanged genuine payload
at partition 2/offset 34. A fresh Spark consumer reused its checkpoint, consumed 1 record,
reported 1 duplicate dropped, and retained exactly 170 accepted Parquet rows.
An ordinary PostgreSQL container restart retained the 270/170/2 counts without volume deletion.
A fresh persistence container resumed its checkpoint successfully; final counts remained
270/170/2 with zero duplicate station/source-time groups.

**Tests:** Host suite with PostgreSQL integration: **22 passed**. Real Spark persistence
test injects a failure after DB commit but before checkpoint completion, then resumes twice
and verifies one logical observation. Synthetic data stays in disposable test schemas and
temporary files, never production Kafka. Original Spark parsing, validation, watermark,
deduplication and restart regression checks also passed on the final image.
Ruff, Compose configuration and diff checks pass.

**Guarantees:** At-least-once projection with idempotent relational state; no claim of
atomic or exactly-once end-to-end delivery. Parquet and PostgreSQL can temporarily differ.
Preserve volumes, Parquet metadata and all checkpoints; watermark exclusions and disk loss
remain documented limitations. See README for bounded/continuous operation and recovery.

**Commit:** `adbafc7e2e62d8a7ae26c954f7e2c9e4d834436f`
(`feat: persist validated streaming observations`)

**Next step:** Stop here; await the user's Milestone 10 scope. Do not reset existing history
or checkpoints. No duplicate collector or continuous Spark process is intentionally left running.

## Milestone 10 — Historical trip integration

**Status:** Complete; implementation and local verification passed.

**Source inspection:** The official City of Austin Socrata dataset `tyfh-5r8s` exposes
14 fields through SODA JSON/CSV plus a bulk CSV export. On 2026-09-29 it reported
**2,916,660 rows and 2,916,660 distinct trip IDs**, spanning 2013-12-12 through 2026-08-31,
with dataset rows updated at 2026-09-04T16:31:18Z. The published update frequency is
“Other,” timestamps are floating/local, and there is no per-row modification timestamp.

**Delivered:** Retrying official API client; numeric trip-ID keyset pagination; durable
high-water state; page/state transactions; idempotent source-trip upserts; America/Chicago
to UTC timestamps; normalized trip/pass/bicycle/type/duration and source kiosk fields;
full raw JSON and dataset provenance; pipeline audits; durable validation rejections; and
an optional Compose service. Explicit range replay addresses older-row reconciliation.
No trip field is interpreted as historical inventory.

**Station investigation:** Historical and current identifiers are different namespaces in
the samples: current GBFS IDs begin at `1`, oldest trips use values such as `2497`, and the
latest 500 trips use IDs such as `10010`, with **0 exact current-ID overlaps**. Matching is
therefore conservative: exact IDs or a unique case/whitespace-normalized name only.
Kiosk `2552` has two common checkout names and dozens of return names in the official data,
so raw role-specific ID/name pairs are preserved and uncertain mappings remain unmatched.

**Genuine verification:** A first ordered ingestion stored **500 distinct genuine trips**
(2013-12-12 through 2013-12-25), 0 rejected. Of 1,000 station endpoints, 211 matched a
unique current name and 789 remained unmatched; 0 matched by ID. Replaying the identical
range left exactly 500 trip rows. A subsequent default incremental run stored the next
**100** trips and advanced the durable cursor from 1,977,167 to 1,978,608.
An ordinary PostgreSQL restart retained **600 trips with 600 distinct source IDs**, the
cursor and provenance without deleting the volume. Across their 1,200 endpoints, 241
matched a unique current name and 959 remain explicitly unmatched; none matched by ID.

**Tests:** Full host suite with PostgreSQL integration: **27 passed**. Tests cover the
actual source schema fixture, local-to-UTC timestamps, duration/calendar validation,
keyset request construction, durable rejection, incremental resume, ID/name matching,
ambiguous/fuzzy non-matches, and replay idempotence. Ruff, historical-profile Compose
validation, and `git diff --check` passed.

**Commit:** `4d60050c829eb442f5aa00919eaf0bff3cdf5310`
(`feat: integrate historical MetroBike trip records`)

**Next step:** Stop here and await the user's Milestone 11 scope. Continue historical
backfill from the stored cursor; do not treat trip activity as station inventory history.

## Milestone 11 — Analytics-ready station data

**Status:** Complete; implementation and local verification passed.

**Delivered:** Migration 004 adds a covering station/time inventory index, a partial
end-station trip index, and seven tested SQL views for latest availability/freshness,
observed inventory history and change deltas, Austin-local hourly patterns, ranked empty/full
observations, operational-status changes, source-kiosk trip trends, and conservatively
matched station utilization indicators. Every model labels its evidence as either
`observed_inventory` or `derived_trip_activity`.

**Coverage semantics:** Empty means an observed zero available bikes; full means an observed
zero available docks. Operational status is independent. Ratios use stored observations,
not elapsed duration. Because unchanged source timestamps are deduplicated, gaps over
90 seconds are labeled `unobserved_or_unchanged` and never filled. Freshness is based on
the verified 30-second source TTL (fresh through 90 seconds, delayed through 10 minutes).
Trip activity remains separate because genuine trips and inventory do not overlap in time.

**Genuine query results:** On **270 inventory observations across 86 stations** and
**600 trips**, the models returned: 86 current rows, 270 history rows, 171 station/hour
rows, 83 constrained-hour rows, 0 observed status-change rows, 416 source-kiosk/hour trip
rows, and 3 matched-station utilization rows. Inventory contained 139 available, 128 empty,
and 3 full observations. There were 184 ambiguous `unobserved_or_unchanged` intervals and
86 latest observations. All 86 latest values were correctly reported stale when measured,
with source ages from 1,796 to 4,237 seconds. Trip trends retained 600 checkouts and 600
returns; matched utilization covered 117 checkouts and 124 returns.

**Measured timings:** Warm local PostgreSQL 16 `EXPLAIN (ANALYZE, BUFFERS)` execution times
were 4.113 ms for current availability, 6.163 ms for hourly patterns, 4.732 ms for the top-20
constraint query, 13.065 ms for 100 kiosk/hour trip rows, and 2.311 ms for station utilization.
These small-data local measurements are not production guarantees; sequential scans were
reasonable at current table sizes.

**Tests:** Full suite with PostgreSQL integration: **30 passed**. New coverage validates
latest selection, freshness, empty/full states, gap visibility, status changes, constraints,
trip-derived labels, and absence of invented inventory. Ruff, all-profile Compose validation,
and `git diff --check` passed.

**Commit reference:** This status is included in `feat: implement availability analytics models`;
resolve its hash with
`git log -1 --format=%H --grep='^feat: implement availability analytics models$'`.
A literal self-hash cannot be embedded without changing that hash.

**Next step:** Stop here and await the user's Milestone 12 scope. Preserve source facts and
view semantics; do not infer continuous availability across collection gaps.

## Milestone 12 — Forecasting feature engineering

**Status:** Complete; implementation and local verification passed. Current genuine history
is explicitly insufficient for multi-horizon model training.

**Delivered:** Migration 005 and a containerized, transactional feature builder store
deterministic supervised datasets in PostgreSQL. Features include station identity, observed
capacity, current/disabled bike and dock counts, operational flags, Austin hour/weekday,
three lags, 30/60/180-minute rolling statistics, prior gap and inventory change rates.
Compatible historical-trip counts and duration aggregates use conservative station links.
Actual nearest future inventory labels are stored for 30/60/90/120/180 minutes with target
time, timing error, capacity, operational state and per-horizon trainability flags.

**Leakage and gaps:** An explicit `as_of` limits source and label facts. Each origin's
ingestion timestamp is its `forecast_created_at`; station and trip predictors exclude facts
ingested later, including late-arriving older timestamps. Capacity comes from the origin
observation, never later station metadata. Outcomes outside the configured ±10-minute
tolerance remain NULL and no inventory is interpolated. Labels that cross a closure or
capacity change remain auditable but are untrainable. Irregular gaps and rolling sample
counts remain explicit.

**Genuine verification:** Dataset `8738eb36-64fc-568a-9831-29bfb46a1d1a` used cutoff
2026-09-29T09:17:10.792Z and stored **270 distinct feature rows across 86 stations**, from
2026-09-28T06:03:46.010Z through 2026-09-29T09:17:00.260Z. There were 184/99/14 rows with
one/two/three lags and gaps of 122–1,528 seconds. It produced **99 available and trainable
30-minute labels** with 148–404-second timing errors, but **0 labels** for 60, 90, 120 and
180 minutes. No label crossed a recorded closure or capacity change. Trip features were
nonzero for 0 rows because the genuine trip backfill was ingested after these forecast
origins. Repeating the exact command returned the same UUID and 270 unique source rows.
No fake production observations or labels were created.

**Tests:** Full suite with PostgreSQL integration: **34 passed**. New tests cover all
horizons, deterministic identity/rebuild, irregular targets, missing outcomes, late-arrival
and trip-ingestion leakage, closures and capacity changes. Ruff, feature-profile Compose
validation, and `git diff --check` passed.

**Commit reference:** This status is included in
`feat: build multi-horizon forecasting features`; resolve its immutable hash with
`git log -1 --format=%H --grep='^feat: build multi-horizon forecasting features$'`.

**Next step:** Stop here and await the user's Milestone 13 scope. Keep genuine collection
running long enough to obtain adequate trainable coverage at every requested horizon before
model fitting; do not infer or synthesize missing production labels.

## Milestone 13 — Baseline forecasting and evaluation

**Status:** Complete; implementation and genuine evaluation passed. Coverage remains
insufficient for learned-model training or longer-horizon evaluation.

**Delivered:** Migration 006 adds durable evaluation runs/results, forecast horizon/source
lineage, and the app-facing `app_station_persistence_forecasts` view. The evaluator implements
current-inventory persistence, a minimum-two-observation 60-minute rolling average, and a
training-only station/target-hour historical mean. It performs unshuffled chronological
60/20/20 splits and persists bike/dock MAE and RMSE, counts, origin/label windows, prediction
support, and explicit insufficiency reasons separately for all five horizons. An optional
Compose feature service runs evaluation and publishes fit-free persistence forecasts.

**Leakage controls:** Persistence and rolling predictions use only the point-in-time-safe
origin row. Historical same-hour aggregates use current observations from the training
partition only and are frozen for validation/test. Targets never become predictors. Results
require at least 10 labeled and supported predictions in every split; insufficient scores
remain NULL rather than being extrapolated from partial data.

**Genuine evaluation:** Run `a5846e4a-8363-52c8-801e-e10721b16398` evaluated feature
dataset `8738eb36-64fc-568a-9831-29bfb46a1d1a`. The 30-minute horizon had 99 labels split
59 train / 19 validation / 21 test. Persistence covered all rows; validation and test bike
and dock MAE/RMSE were all **0.0000**. Origins spanned only 08:33:56–08:36:29Z on
2026-09-29, with holdout labels from 08:59:26–09:01:32Z, so this means the sampled inventories
were unchanged and is not general performance evidence. Rolling support was 0/0/14 and
same-hour support 0/0/0, so both are explicitly insufficient. Horizons 60/90/120/180 had
zero genuine labels and every baseline is marked insufficient with NULL metrics.

**App fallback:** The genuine publication at 2026-09-29T10:20:00.233763Z stored **430
persistence forecasts** for 86 stations × 5 horizons. The serving view returned all 430 and
exposed source ages from 3,780 to 101,774 seconds plus operating flags; consumers can see
that these inputs are stale rather than mistaking forecast publication for fresh collection.

**Tests:** Full suite with PostgreSQL integration: **37 passed**. Baseline coverage validates
chronological ordering, separate bike/dock metrics, every baseline/horizon on synthetic
history, insufficiency gating, durable results, repeated multi-horizon publications and the
app-serving view. Ruff, feature-profile Compose validation, and `git diff --check` passed.

**Commit reference:** This status is included in
`feat: evaluate availability forecasting baselines`; resolve its immutable hash with
`git log -1 --format=%H --grep='^feat: evaluate availability forecasting baselines$'`.

**Next step:** Stop here and await the user's Milestone 14 scope. Continue genuine collection
until all horizons have temporally broad train/validation/test support before training or
comparing a learned model.

## Collector health audit — 2026-09-29

**Status:** Healthy after recovery. Milestone 14 has not started.

**Finding:** The collector is the optional Compose-profile service `collector`; it is not
started by plain `docker compose up`, and no host-side Python collector was running. At the
start of the audit only PostgreSQL, Kafka, and the completed `kafka-init` container existed.
The ignored host SQLite store had stopped at **5 collection cycles, 355 normalized
observations across 86 stations**, with latest source time `2026-09-29T09:17:00.260000Z`
and ingestion time `2026-09-29T09:17:10.791790Z`.

**Recovery:** Starting the collector against a temporary macOS bind mount exposed SQLite
B-tree corruption, so the process was stopped immediately. The original database, WAL/SHM
files, and recovery products remain preserved under ignored
`data/recovery-20260929T1934Z/`; nothing was deleted or fabricated. SQLite recovery plus
retained genuine Kafka payloads produced an integrity-clean, foreign-key-clean operational
database. Before collection resumed it contained **10 recoverable raw cycles, 456 normalized
observations, 357 delivered genuine outbox events, and no pending events**. Seven orphaned
observation rows and three orphaned metric rows were retained in dedicated recovery archive
tables rather than presented as operational data. One damaged raw source document could not
be recovered; its genuine normalized event payloads remain retained in Kafka/outbox.

The clean database now resides in the Docker-managed `collector-data` volume. Exactly one
collector runs with `restart: unless-stopped`, a read-only SQLite integrity/freshness health
check, and no dependency on Kafka, Spark, or PostgreSQL. Kafka delivery remains an optional
outbox drain after the local durable write. Active WAL files must not be bind-mounted across
Docker Desktop's macOS boundary.

**Genuine verification:** Consecutive live source cycles at `2026-09-29T19:54:12Z` and
`2026-09-29T19:54:42Z` increased normalized observations from **456 to 542 to 559**.
An ordinary collector restart preserved the volume and the first resumed cycle at
`2026-09-29T19:55:07Z` increased the count to **576**. All feed requests returned HTTP 200,
the outbox drained to zero, and the source-published 30-second cadence was respected.
After rebuilding with the health check, a before/after interval increased the count from
**810 to 855**. A second ordinary restart returned healthy and persisted another genuine
cycle. At the audit checkpoint the store had **27 collection cycles, 867 normalized
observations across 86 stations**, latest observation source time
`2026-09-29T20:02:01.755000Z`, latest ingestion time
`2026-09-29T20:02:25.414423Z`, SQLite integrity `ok`, and zero pending Kafka events.

**Launch and monitor:** Plain base-profile startup still intentionally omits the collector.
Use exactly these commands and do not run a host collector concurrently:

```sh
docker compose --profile collector up -d --build collector
docker compose --profile collector ps collector
docker compose exec -T collector python -m metrobike_intelligence.collector.status \
  --database /var/lib/metrobike/observations.sqlite3 --max-age-seconds 180
docker compose logs --tail=50 --no-color collector
```

Do not use `docker compose down -v`. An explicit `docker compose stop collector` disables
automatic restart until the `up` command is run again.

**Tests:** Full suite with PostgreSQL integration: **38 passed**. The focused GBFS,
validation, collector-storage, and Kafka-producer suite passed 13 tests. Ruff, all-profile
Compose validation, `git diff --check`, live container health, named-volume mount, restart
policy, ordinary restart, and multi-interval genuine persistence checks passed.

**Commit reference:** This status is included in `fix: restore persistent collector
operation`; resolve its immutable hash with
`git log -1 --format=%H --grep='^fix: restore persistent collector operation$'`.

**Next step:** Stop here after the health audit commit and push. Begin Milestone 14 only on
an explicit future request; keep this single collector and its named volume running.

## Milestone 14 — XGBoost forecasting

**Status:** Implementation complete and tested; production training blocked by insufficient
genuine history. No production XGBoost model or fabricated metric was created.

**Delivered:** Migration 007, a native XGBoost pipeline, and an optional CPU-only Compose
service implement reproducible coverage assessment, training, validation, holdout evaluation,
artifact manifests, PostgreSQL model versioning, inference, and application-serving output.
There are separate bike and dock regressors for every 30/60/90/120/180-minute horizon.
Training uses the leak-free Milestone 12 features, training-only station vocabulary, fixed
parameters/seed, validation early stopping, test-only final scoring, and production refitting
on train plus validation. The manifest retains dataset/model/run identities, exact XGBoost
version, feature order, station vocabulary, parameters, split policy, selected tree counts,
residual scales, and shortage-risk semantics.

**Production gate:** Every horizon must have at least 100 genuine rows in each chronological
60/20/20 partition, 10 represented stations in each partition, and a 168-hour training-origin
span. The all-horizon gate creates no model version or artifact if any horizon fails. Eligible
individual horizons remain explicitly untrained rather than being mistaken for a complete
multi-horizon bundle.

**Bounds and risk:** Inference rejects a stale feature dataset by default. Point predictions
are clipped to nonnegative current usable capacity and proportionally reconciled when bikes
plus docks exceed that capacity. The stored residual-scale bounds use validation RMSE and
are not calibrated intervals. Shortage risk estimates P(available inventory <= 1) with a
Gaussian validation-residual CDF and integer continuity correction; it is bounded to [0,1]
and documented as uncalibrated.

**Genuine outcome:** Deterministic run `aa7767cb-6855-572f-90a9-310f8ffde2e1` assessed
dataset `8738eb36-64fc-568a-9831-29bfb46a1d1a` and finished `insufficient_data`:

| Horizon | Labels | Train / validation / test | Origin / label coverage | Result |
| --- | ---: | ---: | --- | --- |
| 30 min | 99 | 59 / 19 / 21 | origins 2026-09-29 08:33:56–08:36:29Z; holdout labels 08:59:26–09:01:32Z | below 100 rows per split |
| 60 min | 0 | 0 / 0 / 0 | none | no trainable labels |
| 90 min | 0 | 0 / 0 / 0 | none | no trainable labels |
| 120 min | 0 | 0 / 0 / 0 | none | no trainable labels |
| 180 min | 0 | 0 / 0 / 0 | none | no trainable labels |

The same-dataset persistence baseline remains evaluated only at 30 minutes, where its
validation/test bike and dock MAE/RMSE are all 0.0000 on a narrow unchanged-inventory slice.
All longer baseline horizons are insufficient. XGBoost has no MAE/RMSE to compare because it
was not trained; no claim of parity or improvement is made. PostgreSQL contains **0 registered
XGBoost model versions**, and the `model-artifacts` volume is empty.

**Reproducible commands:**

```sh
docker compose --profile database run --rm migrate
docker compose --profile features build xgboost-train
docker compose --profile features run --rm xgboost-train \
  python -m metrobike_intelligence.ml.xgboost_forecasting train \
  --dataset-id 8738eb36-64fc-568a-9831-29bfb46a1d1a
```

The final CPU-only container used XGBoost 3.4.1 and completed a real native booster fit and
prediction smoke test. Synthetic data appears only in automated tests; genuine production
tables received only the truthful insufficient-data assessment.

**Tests:** Full suite with PostgreSQL integration: **41 passed**. New coverage exercises
chronological splitting, capacity reconciliation, residual intervals, shortage risk,
all-horizon gating, durable insufficiency, synthetic training/model registration, manifest
creation, same-dataset baseline linkage, bounded inference, serving-view output, and migration
idempotence. Ruff, all-profile Compose validation, `git diff --check`, the genuine container
gate, empty-artifact verification, and a real XGBoost 3.4.1 native fit/predict smoke test
passed.

**Commit reference:** This status is included in
`feat: implement multi-horizon XGBoost forecasting`; resolve its immutable hash with
`git log -1 --format=%H --grep='^feat: implement multi-horizon XGBoost forecasting$'`.

**Next step:** Stop here and await the user's Milestone 15 scope. Keep collecting genuine
availability and refresh the feature dataset only after sufficient multi-day coverage exists;
do not lower the gate merely to manufacture a production model.

## Milestone 15 — location-aware station recommendations

**Status:** Complete. Pickup and return recommendations are implemented and validated against
genuine live Austin station records. No production XGBoost model exists, so every genuine
validation result was truthfully labeled as a persistence baseline.

**Delivered:** A reusable ranking module and `GET /recommendations` FastAPI endpoint combine
user coordinates, a deterministic walking-time estimate, arrival time, exact-observation
forecast lineage, operational status, inventory freshness, observation support and
shortage/full-station risk. The result returns at most three eligible stations with stable
ranks and plain-language explanations. Exclusion counts distinguish closed/non-serving,
outside-radius, stale, insufficient-history, unsupported-horizon and predicted-unavailable
cases. PostgreSQL loading joins each station's latest observation to its versioned XGBoost
and persistence forecasts without silently accepting stale or mismatched model output.

**Serving rules:** The default search radius is a 2 km estimated walk. Walking distance is
WGS84 great-circle distance × 1.2, converted at 1.4 m/s. Inventory and forecasts must be no
more than 180 seconds old; a served forecast must reference the exact latest observation.
The nearest 30/60/90/120/180-minute horizon must be within 15 minutes of estimated arrival.
Arrivals beyond 180 minutes are unsupported. Normal serving requires at least two station
observations. XGBoost is preferred only when genuinely available; all other estimates are
explicitly `persistence_baseline`. Its logistic shortage/full risk is labeled an
uncalibrated persistence margin heuristic, not a model probability.

**Genuine validation:** At `2026-09-29T20:38:25.559242Z`, the verified live GBFS snapshot
contained 86 joined station records. From downtown coordinates `30.2672,-97.7431`, pickup
validation found 37 stations within the route radius, 20 eligible, 17 predicted unavailable,
and 49 outside the radius. The three returned genuine stations were E 11th/San Marcos
(1,475 m, 18 minutes, 5 bikes), Rainey/Cummings (1,547 m, 19 minutes, 5 bikes), and Barton
Springs/Bouldin@ Palmer Auditorium (1,560 m, 19 minutes, 4 bikes). All were labeled
`persistence_baseline`; no learned forecast or metric was fabricated. The direct live check
uses `--minimum-observations 1` because one snapshot cannot prove history; the application
retains its default two-observation requirement.

A second genuine check at `2026-09-29T20:41:24.062635Z` exercised return recommendations:
all 37 nearby stations were eligible and the top three were W 4th/Congress (138 m, 2 minutes,
14 docks), W 7th/Congress (214 m, 3 minutes, 16 docks), and W 6th/Lavaca (338 m, 5 minutes,
6 docks). They were likewise explicitly labeled as persistence baselines with
`full_station_risk`; no XGBoost estimate was inferred.

**Run and inspect:** Start FastAPI with
`uvicorn metrobike_intelligence.api.main:app --reload`, then request
`/recommendations?latitude=30.2672&longitude=-97.7431&mode=pickup`. A direct, non-persisting
live validation is available with:

```sh
python -m metrobike_intelligence.recommendations \
  --live-gbfs --latitude 30.2672 --longitude -97.7431 \
  --mode pickup --minimum-observations 1
```

**Tests:** Full suite with PostgreSQL integration: **51 passed**. Coverage includes
distance/walking estimates, top-three ranking, pickup and return inventory semantics,
XGBoost preference, explicit persistence fallback, exact observation lineage, model/source
freshness, closed stations, no nearby stations, stale inventory, insufficient observations,
unsupported arrivals, API serialization and versioned database forecasts. Test fixtures are
synthetic; only the separate validation command reads genuine live data.

**Commit reference:** This status is included in
`feat: rank stations by arrival-time availability`; resolve its immutable hash with
`git log -1 --format=%H --grep='^feat: rank stations by arrival-time availability$'`.

**Next step:** Stop here and await the user's Milestone 16 scope. Keep the single collector
running so broader genuine history can eventually support calibrated learned forecasts; do
not present the current persistence heuristic as XGBoost output.

## Milestone 16 — FastAPI backend

**Status:** Complete. The typed FastAPI service is running through Docker Compose and its
health check verifies PostgreSQL over the internal `postgres:5432` service address.

**Delivered:** Eight documented endpoint paths now cover health, station listings, station
detail, historical observations, forecasts, pickup/return recommendations, model metrics and
pipeline status. Strict Pydantic request constraints and response schemas drive the generated
OpenAPI contract. Pagination, station existence, timezone-aware history windows, supported
forecast horizons/sources and coordinates are validated. Missing stations return 404,
invalid inputs return 422, and connection/query failures return sanitized 503 responses.

Station responses retain metadata-only records with nullable inventory and explicit
`unavailable` freshness. Observation history returns stored genuine change events and never
forward-fills gaps. Forecasts select the newest stored row per station/horizon/source and
include algorithm, model version, source observation, source/feed times, prediction bounds,
shortage risks, input/publication ages and a stale flag. A forecast is stale if publication
is over 180 seconds old, its linked observation is missing, or its input was already over
180 seconds old at publication. Model endpoints preserve insufficient-data rows and NULL
metrics. Recommendation serving reuses Milestone 15 without weakening its exact-observation,
status, support or freshness gates.

**Compose operation:** The optional `api` profile builds the standard project image, maps
`${API_PORT:-8000}` to container port 8000, limits local use to 512 MB and 0.5 CPU, waits for
healthy PostgreSQL, restarts unless stopped, and performs a real `/health` database check.
Launch and monitor with:

```sh
docker compose --profile api up -d --build api
docker compose --profile api ps api
docker compose logs --tail=50 --no-color api
```

Interactive docs are at `http://localhost:8000/docs`; the versioned contract is at
`http://localhost:8000/openapi.json`.

**Genuine verification:** The running container and PostgreSQL were both healthy. At
`2026-09-29T21:07:01.407487Z`, `/health` returned **270 genuine station observations** and
latest source time `2026-09-29T09:17:10Z`, truthfully marked `stale`. `/stations` returned
**86 stations**. Station 108 (`12th/Rio Grande`) returned **3** historical observations and
stale freshness. `/forecasts` returned **430** genuine stored forecasts, all explicitly
`persistence_baseline`; no XGBoost rows were invented. `/models/metrics` returned **20**
recorded result rows. `/pipelines/status` returned historical-trip, feature-dataset,
baseline-evaluation, XGBoost-training and station-persistence components. A downtown pickup
request returned zero recommendations with `stale_inventory`, rather than presenting old
PostgreSQL inventory as current.

**Tests:** Full suite with PostgreSQL integration: **56 passed**. New deterministic and
disposable-PostgreSQL tests cover every endpoint, OpenAPI schemas, Docker service
configuration, database-unavailable 503s, missing station 404s, metadata without
observations, empty forecasts, stale inventory, time-window validation, pagination,
genuine-shaped persistence forecasts, insufficient model metrics and pipeline status. Test
records remain confined to disposable schemas. Ruff, Python compilation, Compose validation
and `git diff --check` passed. The only warning is the existing Starlette deprecation notice
for its `httpx`-backed test client.

**Commit reference:** This status is included in
`feat: expose forecasts and recommendations via API`; resolve its immutable hash with
`git log -1 --format=%H --grep='^feat: expose forecasts and recommendations via API$'`.

**Next step:** Stop here and await the user's Milestone 17 scope. Keep the API and the single
collector service running; do not treat PostgreSQL's currently stale inventory as live until
the streaming persistence path catches up.

## Milestone 17 — Consumer-facing Streamlit application

**Status:** Complete. The main Streamlit dashboard is running through Docker Compose,
healthy on port 8501, and reads genuine PostgreSQL-backed records exclusively through the
FastAPI service at the internal `api:8000` address.

**Delivered:** An interactive Austin map centered near UT Austin uses actual station
coordinates and supports pickup/return modes, preset or custom start coordinates, and
30/60/90/120/180-minute map forecasts. Station markers encode selected-mode inventory and
grey out stale, unavailable or non-operational records. The page exposes observed bikes and
docks, selected-horizon predictions, exact XGBoost/baseline/observed-only lineage, source
freshness, operational state, model version and recent genuine observations. The arrival
panel renders up to three API-ranked stations with distance, estimated walk, predicted
arrival inventory, shortage/full risk and explanations. Loading, API error, empty, stale and
no-forecast states never substitute fabricated production data.

The dedicated dashboard image installs only the `dashboard` dependency extra, runs with a
1 GB / 1 CPU Intel Mac-friendly limit, restarts unless stopped, waits for healthy FastAPI,
and exposes a real Streamlit health check. An explicit light theme preserves contrast. The
FastAPI forecast query boundary was corrected after live browser testing proved that an
integer `Literal` rejected HTTP string query values; supported integer horizons are now
validated after parsing, with regression coverage for valid 30-minute and invalid
45-minute requests.

**Run and monitor:** Use:

```sh
docker compose --profile api --profile dashboard up -d --build api dashboard
docker compose --profile api --profile dashboard ps api dashboard
docker compose logs --tail=50 --no-color dashboard
curl -fsS http://localhost:8501/_stcore/health
```

Open `http://localhost:8501`. Stop the UI and API without touching persistent data using
`docker compose stop dashboard api`; never use `down -v` for a routine stop.

**Genuine verification:** Both API and dashboard containers reached healthy state. The
final 1440×1000 browser render displayed **86 genuine stations**, **86 stored 30-minute
forecast rows**, PostgreSQL `OK`, and latest source timestamp `2026-09-29T09:17:10Z`.
Every displayed forecast was truthfully labeled `Baseline`; no XGBoost model was inferred.
Because those records are stale, the map retained grey station context and the API/UI
suppressed recommendations with `stale_inventory`. The genuine evidence screenshot is
`docs/images/milestone-17-dashboard.png`.

**Tests:** Full suite with PostgreSQL integration: **64 passed**. Dashboard tests cover the
FastAPI request contract, safe HTTP errors, pickup/return inventory semantics, forecast
source priority, baseline/observed/stale presentation, empty recommendation messaging and
Compose configuration. The valid forecast-query regression also passed. Ruff, formatting,
Compose profile validation, container health checks, live browser inspection and screenshot
inspection passed. The only warning is the existing Starlette test-client deprecation.

**Commit reference:** This status is included in
`feat: build interactive Austin station map`; resolve its immutable hash with
`git log -1 --format=%H --grep='^feat: build interactive Austin station map$'`.

**Next step:** Stop here and await the user's Milestone 18 scope. Keep genuine collection
and streaming persistence healthy so station freshness can recover; the dashboard must
continue suppressing recommendations while its PostgreSQL source remains stale.

## Milestone 18 — data pipeline and forecasting monitoring

**Status:** Complete. The monitoring API and Streamlit operations view are running through
Docker Compose and display genuine local facts with explicit `available`, `unavailable`,
`stale`, and `insufficient_history` states. The collector was not restarted or made
dependent on monitoring.

**Delivered:** `GET /monitoring` combines read-only collector SQLite counters, Kafka topic
metadata/watermarks, durable Spark checkpoint/Parquet evidence, PostgreSQL persistence and
source lag, registered model/training facts, and a bounded process-local API latency window.
Strict Pydantic schemas document every state. The API mounts `collector-data` and
`spark-state` read-only and never consumes Kafka messages or commits offsets. Middleware
records route-normalized sample/error counts plus mean, p95 and maximum latency and adds a
`Server-Timing` header. The Streamlit sidebar now switches between the ride planner and a
monitoring page with component cards, genuine validation counts, recorded evaluation
metrics and durable pipeline-run rows. Missing facts remain absent or explicitly
unavailable rather than becoming display defaults.

Kafka health deliberately combines two different facts: broker/topic reachability and the
collector's durable delivery evidence. A reachable broker is marked stale when the outbox
contains recorded delivery failures. Kafka message count is the current retained
high-minus-low watermark total, not an all-time count. Spark state is based on checkpoint
activity and cannot by itself prove a driver process is running. API latency is a maximum
2,000-request memory window and resets with the API process; database/model/run facts are
durable.

**Genuine verification:** At the final browser render on `2026-09-30`, the monitoring page
showed **86 stations, 596 collection cycles, 13,172 normalized collector observations**, and
latest collection around `2026-09-30T02:13Z`; collector integrity/freshness was available.
It also showed **38,012 quarantined records** with their genuine rejection categories.
Kafka broker metadata was reachable with three in-sync partitions and **11,416 retained
topic messages**, but delivery health was correctly **stale** because **1,649** collector
events were pending and **500** had recorded delivery timeouts; the oldest pending event was
from `2026-09-30T01:31Z`. Collection continued independently and no pending event was
deleted or fabricated.

Spark was truthfully **stale**: 76 checkpoint files existed, with 7 accepted and 3
quarantine Parquet files, but the newest checkpoint was
`2026-09-29T09:22:09.574871Z`. PostgreSQL was likewise **stale**, containing **270 genuine
observations across 86 stations**, 170 streaming receipts, latest source time
`2026-09-29T09:17:10Z`, and latest receipt write
`2026-09-29T09:19:42.867184Z`. The model panel showed persistence version `1`, **430 stored
forecasts, 0 XGBoost versions**, and `insufficient_history`. Actual metric rows showed the
narrow 30-minute persistence sample (99 labels, zero recorded holdout error) and preserved
NULL metrics/insufficiency for unsupported methods and horizons. The rendered latency panel
contained 9 measured requests, zero server errors, and a measured 304.5 ms p95 at that
instant; these restart-scoped values are not presented as a durable SLO.

**Run and monitor:** Start only the presentation services while preserving the independent
collector:

```sh
docker compose --profile api --profile dashboard up -d --build api dashboard
curl -s http://localhost:8000/monitoring | python -m json.tool
docker compose --profile api --profile dashboard ps api dashboard
docker compose logs --tail=50 --no-color api dashboard collector
```

Open `http://localhost:8501` and select **Pipeline monitoring**. At verification, API,
dashboard, collector, Kafka and PostgreSQL containers were all Docker-healthy even though
the data-path monitor correctly exposed delivery and persistence staleness; container health
is not treated as end-to-end pipeline health.

**Tests:** Full suite with PostgreSQL integration: **71 passed**. New tests cover latency
windows, collector counters/freshness, broker watermarks without commits, outbox-failure
correlation, Spark available/stale/unavailable state, PostgreSQL lag, model history gates,
the typed `/monitoring` endpoint, read-only Compose mounts and dashboard HTTP contracts.
Ruff, targeted formatting, Python compilation, all-profile Compose validation,
`git diff --check`, live endpoint inspection, container health and browser accessibility
inspection passed. The only warning is the existing Starlette test-client deprecation.

**Commit reference:** This status is included in
`feat: add pipeline and model monitoring`; resolve its immutable hash with
`git log -1 --format=%H --grep='^feat: add pipeline and model monitoring$'`.

**Next step:** Stop here and await the user's Milestone 19 scope. Preserve all volumes and
the single collector. The Kafka delivery backlog and stopped/stale Spark/PostgreSQL path are
now visible and should be investigated before treating serving data as current; do not
erase or replay durable state merely to make the dashboard green.

## Milestone 19 — Comprehensive integration tests and benchmarking

**Status:** Complete. The genuine path was recovered and verified from live Austin GBFS
through collector, Kafka, Spark, PostgreSQL, feature engineering, baseline publication,
FastAPI and the rendered Streamlit application. No volume, historical row or collected
observation was deleted.

**Critical fix:** The Milestone 18 Kafka alert was a real long-lived producer failure, not a
monitoring false positive. A fresh producer published one existing genuine pending outbox
event successfully, while the collector's old client had repeatedly timed out. An ordinary
collector restart then created a fresh client and drained the full durable backlog in 500-row
batches. `KafkaObservationPublisher` now purges and recreates its managed client after a
flush timeout so later cycles re-resolve a replaced broker; the original SQLite-first path
and pending rows remain intact. At final audit the collector was healthy with **641 source
snapshots, 14,204 normalized observations, 0 pending Kafka events and 0 failed events**.

**Genuine end-to-end verification:** The first bounded Spark catch-up reached all Kafka end
offsets, retained **13,614 accepted / 0 quarantined** production rows and completed in
44.27 seconds. Its last non-empty micro-batch processed 479 inputs at **350.7 rows/second**.
Spark-to-PostgreSQL persistence wrote 13,444 new receipts in 30.04 seconds. After restart,
Spark consumed only 91 newly collected events and persistence added exactly 91 receipts.
The final database held **86 stations, 13,805 availability observations, 13,705 streaming
receipts and zero duplicate event-ID groups**; the other 100 rows are the original safe
SQLite import. Exact lineage for genuine event `d62d0249-9c24-5da0-9e12-7e146f5a373e`
was source time `2026-09-30T02:29:17.010Z` → Kafka partition 1 offset 5905 → PostgreSQL
at `2026-09-30T02:30:29.817695Z`.

**Features and forecasting:** Genuine dataset
`88e27830-bff1-5ad0-8896-766ac93ad1b7` produced **13,805** feature rows, with label coverage
of 11,912 / 9,583 / 8,351 / 7,151 / 6,471 at 30 / 60 / 90 / 120 / 180 minutes. Persistence
test bikes MAE/RMSE was 0.314/0.833, 0.538/1.160, 0.755/1.494, 0.857/1.512 and
1.259/1.944 respectively; dock metrics are recorded in `docs/INTEGRATION_TESTING.md`.
XGBoost truthfully remained `insufficient_data` at every horizon because the training-origin
span is below 168 hours. No artifact, model version or learned score was fabricated.

**Benchmark:** Twenty sequential requests to each API boundary and Streamlit health all
returned HTTP 200. Measured API p95 ranged from **21.8 ms** (`/models/metrics`) to
**267.7 ms** (`/monitoring`); station-list p95 was 100.9 ms and recommendation p95 was
52.9 ms. Streamlit-health p95 was 43.1 ms. One genuine three-document GBFS retrieval and
normalization took **333.6 ms** and returned 86 metadata plus 86 status records. These are
one-run local Intel Mac measurements, not load-test capacity or an SLO.

**Coverage and tests:** The host suite with disposable PostgreSQL schemas passed
**75 tests**. It covers source retry/downtime, valid/invalid/missing/stale/duplicate records,
collector durability, Kafka delivery failures and producer-timeout recovery, chronological
feature leakage prevention, all forecast/recommendation cases, endpoint 404/422/503 behavior,
monitoring and dashboard contracts. The real Spark fixture suite passed schema parsing,
invalid/missing data, normalization, watermark/deduplication and checkpoint restart. The
separate persistence suite intentionally crashed after PostgreSQL commit but before Spark
checkpoint, then passed replay/restart logical uniqueness. Ruff, Python compilation, every
Compose profile, `git diff --check`, live container health and browser rendering were also
verified. The sole warning is the existing Starlette `httpx` test-client deprecation.

**Reproduce and limitations:** Full commands, environment and measurements are recorded in
`docs/INTEGRATION_TESTING.md`. The independent collector remains running with
`restart: unless-stopped`; monitor it with:

```sh
docker compose --profile collector ps collector
docker compose exec -T collector python -m metrobike_intelligence.collector.status \
  --database /var/lib/metrobike/observations.sqlite3 --max-age-seconds 180
docker compose logs --tail=50 --no-color collector
```

Spark remains a bounded/on-demand checkpointed service, so PostgreSQL becomes stale again as
the always-on collector advances. Kafka remains single-node local development infrastructure,
and source downtime was tested with deterministic HTTP fixtures rather than disrupting the
public service. Delivery is documented as at-least-once with idempotent event persistence,
not exactly-once end to end.

**Commit reference:** This status is included in
`test: validate end-to-end data pipeline`; resolve its immutable hash with
`git log -1 --format=%H --grep='^test: validate end-to-end data pipeline$'`.

**Next step:** Stop here. Await the user's Milestone 20 scope; do not start it in this
session. Preserve all named volumes and the single healthy collector.

## Milestone 20 — Final deployment verification, CI, and portfolio documentation

**Status:** Complete. The private repository now has a reproducible local deployment guide,
an automated GitHub Actions quality gate, evidence-based portfolio documentation, and an
audited handoff. No generated observation, database, Parquet file, credential, local
environment file or model artifact was added to Git.

**Deployment recovery and verification:** The initial audit found all five application
containers marked healthy, but Kafka accepted TCP connections while protocol requests and
its real health command timed out. An ordinary Kafka restart could not complete because the
Docker engine did not receive the container exit event. Docker Desktop was safely restarted
without removing containers or volumes. The documented all-profile `up -d --build --wait`
path then returned PostgreSQL, Kafka, the collector, FastAPI and Streamlit to healthy state.
Migrations were current, Kafka topic initialization was idempotent, and both station topics
retained their expected partition layout.

All six named volumes were verified: `postgres-data`, `collector-data`, `kafka-data`,
`spark-state`, `spark-ivy`, and `model-artifacts`. PostgreSQL retained exactly **13,805
availability observations, 13,705 streaming receipts, 600 genuine historical trips, and 860
forecasts** across the engine restart. The collector retained its SQLite history, drained
**412** accumulated outbox events, and resumed genuine 30-second polling. At the final
status snapshot it was healthy with SQLite integrity `ok`, **700 source snapshots, 15,765
normalized change observations, 86 stations, 44,363 quarantine records, and 0 pending / 0
failed Kafka events**. Consecutive logs through `2026-09-30T03:50:32Z` proved multiple new
cycles and acknowledged Kafka deliveries after restart.

The API and Streamlit health endpoints returned HTTP 200. A live browser render showed the
genuine 86-station UT Austin-centered map, 86 stored 30-minute forecast rows, baseline
lineage, station details, the stale PostgreSQL warning, and correct recommendation
suppression. A post-restart ten-sample smoke benchmark returned 10/10 HTTP 200 for every
FastAPI boundary and Streamlit health. The more rigorous Milestone 19 20-sample benchmark
remains the published comparison: p95 ranged from 21.8 ms for model metrics to 267.7 ms for
monitoring, with 100.9 ms station-list and 52.9 ms recommendation p95.

**CI and documentation:** `.github/workflows/ci.yml` now runs on pushes and pull requests
to `main` using Python 3.12 and an ephemeral PostgreSQL 16 service. It installs all project
extras, rejects forbidden tracked artifacts, files over 5 MiB and common credential
patterns, runs Ruff and Python compilation, validates every Compose profile, and runs the
complete test suite. The README now documents the business problem, real architecture,
stack, Intel Mac resource choices, exact first-run and monitoring commands, genuine
screenshot, schema, feature/forecast methodology, recommendation policy, measurements,
recovery procedures, limitations, and evidence-gated résumé claims. ADR-025 records the
final deployment/CI boundary and unsupported-claim policy.

**Forecasting truth:** Genuine dataset
`88e27830-bff1-5ad0-8896-766ac93ad1b7` still has 13,805 feature rows and label coverage of
11,912 / 9,583 / 8,351 / 7,151 / 6,471 at 30 / 60 / 90 / 120 / 180 minutes. Persistence
test bikes MAE/RMSE remains 0.314/0.833, 0.538/1.160, 0.755/1.494, 0.857/1.512 and
1.259/1.944 respectively. XGBoost remains `insufficient_data` because the genuine
training-origin span is below 168 hours; there are **0 XGBoost model versions** and no
fabricated learned metrics or artifact.

**Repository and claim audit:** Git had **20 genuine commits before this milestone** and
will have 21 after its single commit. GitHub CLI verified
`https://github.com/rohithchad/austin-metrobike-intelligence` is the existing **private**
repository with `main` as its default branch. The tracked-file audit found no `.env`,
generated data/model artifact, common credential signature, or file over 5 MiB. The
implementation supports claims about the end-to-end local platform, transactional outbox,
idempotent replay/recovery, leak-free features, evaluated baselines, typed API, map,
monitoring and automated tests. It does not support claims of trained production XGBoost,
exactly-once delivery, millions of ingested trips, continuous Spark, high availability,
cloud production deployment or production SLOs.

**Tests:** Full local suite on macOS 15.7.7 / Intel x86_64 with Python 3.13.15 and
PostgreSQL 16: **75 passed, 1 existing Starlette/httpx deprecation warning in 8.92 seconds**.
Ruff, Python compilation, all-profile Compose validation, workflow YAML parsing,
`git diff --check`, private-repository verification, tracked artifact/credential/size
audit, Docker health checks, live endpoint checks, the ten-sample post-restart benchmark,
collector interval/log inspection and live Streamlit browser inspection passed.

**Commit reference:** This status is included in
`docs: finalize reproducible project deployment`; resolve its immutable hash with
`git log -1 --format=%H --grep='^docs: finalize reproducible project deployment$'`.

**Next step:** The planned 20 milestones are complete; stop here. Continue genuine
collection without deleting volumes. Before claiming learned-model readiness, let the
source history exceed the 168-hour gate, run bounded Spark persistence, rebuild features,
train/evaluate XGBoost chronologically, and accept it only if genuine holdout evidence
supports the promotion.

## Post-Milestone 20 — Continuous serving-path operation

**Status:** Complete. At the user's request, the existing checkpointed Spark transformation
and PostgreSQL persistence jobs now run continuously as supervised Docker Compose services
instead of requiring periodic bounded catch-up commands.

**Delivered:** Both `spark` and `spark-persist` use their existing 30-second triggers,
shared durable `spark-state` archive/checkpoints, 2 GB / 2 CPU resource limits and
`restart: unless-stopped`. Persistence starts after PostgreSQL is healthy and the
transformation service has started. Bounded `--available-now` execution remains available
for maintenance and deterministic checks, but must never run concurrently against the same
checkpoints. README, architecture, integration-history notes and ADR-026 now describe the
continuous single-machine operating model and its 7 GB Docker Desktop budget.

**Genuine verification:** The services resumed the existing checkpoints, caught up the
four-hour Kafka/Parquet backlog without resetting state, and kept processing after an
ordinary restart of both containers. At the post-restart verification snapshot, the
collector was available with **17,607 observations** and zero Kafka backlog; Kafka was
available with **17,501 retained messages**; Spark was available with a current checkpoint;
and PostgreSQL was available with **17,543 observations, 17,443 streaming receipts, 86 fresh
stations, 51-second source age and 42-second collector lag**.

The genuine pickup recommendation request near UT Austin returned `status=ok`, 22 nearby
stations, 11 eligible stations and three ranked results. W 22nd/Pearl ranked first with six
observed bikes and an estimated 11-minute walk, followed by W 28th/Rio Grande and
W 23rd/San Gabriel. All were explicitly labeled as current-inventory persistence baselines;
no learned forecast was implied.

**Tests:** Full PostgreSQL-backed suite: **76 passed, 1 existing Starlette/httpx deprecation
warning in 12.92 seconds**. Ruff, Python compilation, every Compose profile, diff checks,
restart-policy inspection, checkpoint recovery, live monitoring freshness, zero Kafka
backlog and the genuine recommendation endpoint passed.

**Commit reference:** This status is included in
`ops: run Spark persistence continuously`; resolve its immutable hash with
`git log -1 --format=%H --grep='^ops: run Spark persistence continuously$'`.

**Operations:** Keep Docker Desktop running and leave exactly one instance of each service.
Monitor with:

```sh
docker compose --profile streaming --profile processing ps spark spark-persist
docker compose --profile streaming --profile processing logs --tail=100 spark spark-persist
curl -fsS http://localhost:8000/monitoring | python -m json.tool
```

Stop here. Do not run bounded Spark jobs while these continuous services are active. XGBoost
still requires sufficient genuine history and chronological evaluation before promotion.

## Post-Milestone 20 — Fresh observed map fallback

**Status:** Complete. The dashboard no longer lets a stale forecast row make a station with
fresh observed inventory appear grey.

**Behavior:** Forecast selection now admits only non-stale rows, preferring XGBoost and then
the persistence baseline. If no fresh forecast exists, the map uses the station's latest
fresh observed bike/dock count, labels it `Observed now · no forecast available`, and applies
the normal green/amber/red inventory thresholds. Genuinely stale, unavailable, closed or
mode-ineligible stations remain grey.

**Tests:** The dashboard suite includes a regression case where a stale zero-bike XGBoost
row is ignored in favor of a fresh six-bike observation, producing a green marker with no
forecast attached. The PostgreSQL-backed suite passed **77 tests** with the one existing
Starlette/httpx deprecation warning; Ruff and `git diff --check` also passed.

**Live verification:** After rebuilding the API/dashboard images, both services were
healthy. The genuine +30-minute pickup view received 86 forecast rows and correctly
identified all 86 as stale, used observed fallbacks for all 86 stations, and rendered 86
colored markers with zero grey markers. A browser reload visually confirmed the live map's
green/amber/red markers and fresh recommendations.

**Commit reference:** This status is included in `fix: ignore stale forecasts on station
map`; resolve its immutable hash with
`git log -1 --format=%H --grep='^fix: ignore stale forecasts on station map$'`.

## Post-Milestone 20 — Map-selected trip origin and distance-first ranking

**Status:** Complete. The ride planner now begins without an assumed starting point. The
default `Click the map` mode accepts an arbitrary map click, stores the validated coordinate
for the browser session, displays it as the blue origin marker, and provides a clear action.
Preset Austin locations and custom coordinates remain available.

**Conditional recommendations:** `Best at your arrival` displays only a prompt and makes no
recommendation request until a start exists. After selection, the genuine API response is
loaded and the top three are rendered. The map moved from PyDeck to Folium's interactive
Streamlit component because PyDeck selection reports existing objects but not arbitrary
background coordinates. OpenStreetMap tiles require no project API key.

**Ranking policy:** Distance now contributes **49%** of the deterministic score. The other
weights were redistributed to risk **26%**, inventory margin **18%**, and freshness **7%**,
preserving a total of 100%. Every recommendation's explanation exposes those exact weights.

**Verification:** The PostgreSQL-backed suite passed **79 tests** with the one existing
Starlette/httpx deprecation warning; Ruff and diff checks passed. Rebuilt API and dashboard
containers were healthy. In the live browser, the initial view showed no recommendations;
clicking the map selected `30.29077, -97.74755`, added the clear control and blue origin,
and returned three genuine recommendations. The first was W 23rd/San Gabriel at 451 metres,
and its expanded explanation reported the 49/26/18/7 score weights.

**Commit reference:** This status is included in `feat: select trip origin from map`; resolve
its immutable hash with
`git log -1 --format=%H --grep='^feat: select trip origin from map$'`.

## Post-Milestone 20 — Double-click origin pin

**Status:** Complete. Starting-point selection now requires a map double-click and renders a
red pin icon rather than a blue circle. Leaflet's default double-click zoom is disabled so
the gesture has one unambiguous purpose; ordinary single clicks do not select a start or
trigger recommendations. Preset and custom-coordinate modes use the same pin marker.

**Implementation:** A small Folium macro replaces streamlit-folium's map-level single-click
bridge after component initialization, listens for `dblclick`, and returns only the validated
latitude/longitude through the existing component channel. Station interactions remain
available because only the map-level origin listener is replaced.

**Tests and live verification:** The PostgreSQL-backed suite passed **80 tests** with the
one existing Starlette/httpx deprecation warning; Ruff and diff checks passed. The rendered
map regression test confirms double-click zoom is disabled, the ordinary click listener is
removed, and the double-click channel restores the pre-gesture zoom before forwarding the
selected coordinate. In the rebuilt live dashboard,
an ordinary click left the origin unset and recommendations hidden. A true double-click on
open map space selected `30.25314, -97.73399`, placed the red pin, and displayed three genuine
recommendations; the first was Nash Hernandez/East @ RBJ South at 157 metres. The map scale
remained `1 km / 1 mi` throughout the selection.

**Commit reference:** This status is included in `fix: require double-click for map origin`;
resolve its immutable hash with
`git log -1 --format=%H --grep='^fix: require double-click for map origin$'`.

## Post-Milestone 20 — Reliable two-click origin selection

**Status:** Complete. The embedded map now recognizes two clicks at the same location within
800 milliseconds, with up to 24 pixels of pointer movement. This preserves the intentional
two-click requirement while avoiding dependence on a browser-native `dblclick` event that
could be lost when the iframe or a station circle received focus.

**Immediate visual feedback:** When the selected coordinate changes, the dashboard stores it
and triggers one guarded Streamlit rerun. The sidebar coordinate, red pin, and recommendations
therefore render after the first two-click gesture instead of lagging until another map
interaction. Repeated component state with the same coordinate does not cause a rerun loop.

**Verification:** The dashboard suite passed **12 tests**, and the PostgreSQL-backed full
suite passed **81 tests** with the one existing Starlette/httpx deprecation warning. In a
clean live browser session, two ordinary clicks 180 milliseconds apart directly on a station circle selected
`30.27597, -97.74739`; the sidebar immediately displayed that coordinate, the red pin appeared,
and three genuine recommendations rendered. The map retained its `1 km / 1 mi` scale.

**Commit reference:** This status is included in `fix: make map origin selection immediate`;
resolve its immutable hash with
`git log -1 --format=%H --grep='^fix: make map origin selection immediate$'`.

## Post-Milestone 20 — Interactive station selection and UI refinement

**Status:** Complete. A single click on any station circle now selects that station using its
stable GBFS station ID. The selected circle grows, receives a high-contrast outline, and is
centered at a closer map zoom. A rider-facing panel directly below the map shows the station
name, current bikes and docks, selected-horizon availability, estimate source, freshness, and
station ID. Clicking the selected circle again or using `Deselect` clears the selection.

**Recommendation linking:** Each top-three recommendation uses its station name as a map
selection control. Choosing one centers and highlights the corresponding genuine station and
opens the same details panel. Station clicks are isolated from the empty-map two-click origin
gesture, so inspecting a dot cannot accidentally move the trip start.

**Visual and information architecture:** The consumer view now uses a restrained, flat visual
system with a compact product header, lighter borders, reduced rounding, and no decorative
gradient hero. Rider metrics no longer expose PostgreSQL status. The separate `Developer
operations` workspace contains collector, Kafka, Spark, PostgreSQL, pipeline-run, API-latency,
and model diagnostics under an explicit technical heading.

**Verification:** The dashboard suite passed **13 tests**, and the PostgreSQL-backed full suite
passed **82 tests** with the one existing Starlette/httpx deprecation warning. Live browser
verification selected station `108` from a map dot, displayed and cleared its details panel,
then selected recommendation `55` (Guadalupe/West Mall @ University Co-op), centered the map,
rendered its outlined marker and showed its genuine 6-bike/9-dock observation. The developer
workspace showed current collector, Kafka, Spark, PostgreSQL, model, and pipeline measurements.

**Commit reference:** This status is included in `feat: refine interactive station experience`;
resolve its immutable hash with
`git log -1 --format=%H --grep='^feat: refine interactive station experience$'`.

## Post-Milestone 20 — Compact recommendations and synchronized station details

**Status:** Complete. Recommendation controls no longer prefix station addresses with a pin
icon. The top-three list uses a compact one-line summary for distance, walking time,
arrival inventory, risk, and estimate source, allowing all three recommendations to align
within the map's vertical footprint at the tested desktop size. With no starting location,
the rider prompt now explicitly says to double-click an empty area of the map.

**Station details synchronization:** Selecting a station from the map or recommendation list
now updates the lower `Station details` dropdown to that same GBFS station. The dropdown is
still interactive, so riders can manually inspect any other station without changing the map
selection.

**Verification:** The dashboard-focused suite passed **13 tests**. The full PostgreSQL-backed
suite passed **82 tests** with the one existing Starlette/httpx deprecation warning; Ruff and
diff checks passed. In the rebuilt live dashboard, choosing the `UT Tower` start rendered all
three compact recommendations beside the map with no address pin icons. Selecting
`#2 · W 22nd/Pearl` highlighted its marker and synchronized the lower dropdown to
`W 22nd/Pearl · 100` while leaving the dropdown enabled.

**Commit reference:** This status is included in `fix: refine recommendation layout and station details`;
resolve its immutable hash with
`git log -1 --format=%H --grep='^fix: refine recommendation layout and station details$'`.

## Post-Milestone 20 — Reliable first-interaction origin updates

**Status:** Complete. The `Why this rank` expanders were removed from the rider-facing
recommendation list. Preset locations and map-origin double-clicks now commit their selected
coordinates before the Streamlit component rerun begins. The rendered map identity includes
the active origin, station selection, forecast horizon, mode, and selection mode, preventing
an earlier component instance from briefly restoring stale state.

**Verification:** The dashboard-focused suite passed **13 tests**, and the full
PostgreSQL-backed suite passed **82 tests** with the one existing Starlette/httpx deprecation
warning; Ruff and diff checks passed. In the rebuilt live dashboard, the first selection of
`UT Tower` worked, the first subsequent selection of `West Campus` worked, and one double-click
after clearing the origin immediately stored `30.28486, -97.73403`, displayed the red marker,
and loaded three genuine recommendations. No rank expanders remained in the live view.

**Commit reference:** This status is included in `fix: make map origin updates reliable`;
resolve its immutable hash with
`git log -1 --format=%H --grep='^fix: make map origin updates reliable$'`.

## Post-Milestone 20 — Recommendation spacing and rider metrics

**Status:** Complete. The recommendation list now adds a full rem of vertical separation
after each station summary so the three choices are easier to scan without exceeding the map
height. The rider health strip no longer displays the total `Map stations` count; it retains
only available estimates, live-data freshness, and the latest update time.

**Verification:** The dashboard-focused suite passed **13 tests**, and the full
PostgreSQL-backed suite passed **82 tests** with the one existing Starlette/httpx deprecation
warning; Ruff and diff checks passed. The rebuilt live dashboard displayed the three-metric
health strip and visibly separated recommendation choices for a `UT Tower` start.

**Commit reference:** This status is included in `style: improve recommendation spacing`;
resolve its immutable hash with
`git log -1 --format=%H --grep='^style: improve recommendation spacing$'`.

## Post-Milestone 20 — Recommendation dividers

**Status:** Complete. Recommendation metrics remain below their corresponding station button.
Subtle one-pixel divider lines now separate recommendation one from two and two from three,
improving scanability without adding a divider after the final option.

**Verification:** The dashboard-focused suite passed **13 tests**, and the full
PostgreSQL-backed suite passed **82 tests** with the one existing Starlette/httpx deprecation
warning; Ruff and diff checks passed. Live verification with a `UT Tower` start displayed
three genuine recommendations with exactly two dividers and preserved the button-first order.

**Commit reference:** This status is included in `style: separate station recommendations`;
resolve its immutable hash with
`git log -1 --format=%H --grep='^style: separate station recommendations$'`.
