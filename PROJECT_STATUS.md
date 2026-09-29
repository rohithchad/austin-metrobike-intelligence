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

**Commit:** pending

**Next step:** Milestone 8 may consume station observation events for downstream processing;
it should use `event_id` for idempotence and treat schema version `1.0` as the contract.
