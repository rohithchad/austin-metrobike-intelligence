# Austin MetroBike Intelligence

A locally runnable data platform that turns genuine Austin MetroBike GBFS feeds into
operational data, availability forecasts, an API, and an interactive dashboard.

## Current scope

Milestone 1 establishes the project structure and developer tooling only. It does not
collect data, run Kafka/Spark jobs, train a model, or expose product endpoints beyond a
minimal API health check.

Milestone 2 adds a reusable client for Austin's live GBFS 3.0 discovery, station
information, and station status feeds. It normalizes the published multilingual station
metadata, capacities, availability counts, and timestamps. The client returns the
publisher's TTL as `poll_after_seconds`; callers must wait at least that long before the
next snapshot rather than using a hard-coded polling interval.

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
   Later pipeline milestones use `python -m pip install -e ".[pipeline,dev]"`.
3. Copy `.env.example` to `.env` and change local values as needed.
4. Run tests: `python -m pytest`.
5. Start local infrastructure when Docker Desktop is running: `docker compose up -d`.

Docker images and compose settings are multi-platform and use modest, single-node local
defaults suitable for an Intel Mac. Service volumes are intentionally ignored by Git.

## Project convention

Every future session begins by reading `PROJECT_STATUS.md`. A session completes exactly
one meaningful milestone, runs relevant tests, reviews the diff, commits the scoped work
(including the updated status), pushes it to `origin`, verifies the push, and stops.

See [ARCHITECTURE.md](ARCHITECTURE.md) for system boundaries and
[DECISIONS.md](DECISIONS.md) for initial technical choices.
