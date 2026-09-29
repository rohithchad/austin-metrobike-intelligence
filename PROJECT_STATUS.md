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

**Commit:** pending

**Next step:** Milestone 6 may introduce Kafka publication while preserving quality codes,
quarantine records, and counters as part of the event contract.
