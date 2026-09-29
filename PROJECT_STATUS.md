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

**Commit:** pending

**Next step:** Milestone 3 may introduce the scheduled collection process and Kafka
publication; it must use `StationSnapshot.poll_after_seconds` for its cadence.
