# Austin MetroBike Intelligence

A locally runnable data platform that turns genuine Austin MetroBike GBFS feeds into
operational data, availability forecasts, an API, and an interactive dashboard.

## Current scope

The foundation, live GBFS integration, and independent persistent collector are complete.
Kafka/Spark processing, forecasting, and product endpoints beyond a minimal API health
check remain later milestones.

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
   Later pipeline milestones use `python -m pip install -e ".[pipeline,dev]"`.
3. Copy `.env.example` to `.env` and change local values as needed.
4. Run tests: `python -m pytest`.
5. Start local infrastructure when Docker Desktop is running: `docker compose up -d`.

## Run the genuine collector

The collector persists its database outside Git. To collect one genuine source snapshot:

```sh
python -m metrobike_intelligence.collector.service --database data/observations.sqlite3 --once
```

To keep it collecting continuously (one instance only), use:

```sh
docker compose --profile collector up -d collector
```

It uses the source-published TTL between cycles and writes to the durable `collector-data`
Docker volume. Inspect the live count with
`sqlite3 data/observations.sqlite3 'SELECT COUNT(*) FROM station_observations;'` for a
host-run collector, or `docker compose exec collector sqlite3 /var/lib/metrobike/observations.sqlite3 'SELECT COUNT(*) FROM station_observations;'`
for the container. Stop the one collector with `docker compose --profile collector stop collector`.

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

## Project convention

Every future session begins by reading `PROJECT_STATUS.md`. A session completes exactly
one meaningful milestone, runs relevant tests, reviews the diff, commits the scoped work
(including the updated status), pushes it to `origin`, verifies the push, and stops.

See [ARCHITECTURE.md](ARCHITECTURE.md) for system boundaries and
[DECISIONS.md](DECISIONS.md) for initial technical choices.
