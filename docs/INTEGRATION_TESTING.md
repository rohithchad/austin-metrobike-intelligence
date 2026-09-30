# Integration testing and benchmark record

Milestone 19 verifies the implemented system as a chain of real boundaries, while keeping
synthetic invalid and failure cases out of production topics and tables. Measurements below
are observations from one local run on 2026-09-29/30, not service-level guarantees.

> Historical note: this document records the bounded Milestone 19 verification run. After
> Milestone 20, the user elected to run the same checkpointed Spark transformation and
> persistence jobs continuously under Compose supervision; see README and ADR-026.

## Tested environment

- Host: macOS 15.7.7 (24G720), Intel `x86_64`
- Host test runtime: Python 3.13.15
- Docker client/server: 29.8.1; Linux `amd64` Docker VM
- Docker Compose: v5.5.1
- Kafka: Apache Kafka 3.9.0, single-node KRaft
- Spark: 3.5.3, Java 11, `local[2]`, 1 GB driver heap, 2 GB container limit
- PostgreSQL: 16 Alpine

## Verification matrix

| Concern | Evidence |
| --- | --- |
| Genuine GBFS retrieval and schema | Live benchmark normalized 86 metadata and 86 status records; `tests/test_gbfs.py` covers the current schema, retry/backoff, source downtime and schema errors. |
| Collector durability and validation | Live SQLite counts/logs plus collector storage/validation tests cover persistence, stale/missing/invalid events, duplicates and continuing after a bad record. |
| Kafka delivery and recovery | A genuine durable outbox event was replayed to Kafka. The collector restart drained the existing backlog. Producer tests cover successful delivery, broker failure, timeouts and client recreation. |
| Spark parsing and restart | The real Kafka catch-up reached current end offsets. `/app/spark_checks.py` covers parsing, missing/invalid data, normalization, watermark handling, deduplication and checkpoint restart. |
| PostgreSQL/Parquet idempotence | The live database had zero duplicate event-ID groups. `/app/spark_persistence_checks.py` intentionally crashes after commit but before checkpoint, then verifies replay/restart uniqueness. |
| Leak-free features and forecasts | Disposable-schema tests enforce as-of feature inputs and chronological splits. The genuine feature build and baseline evaluation are recorded below. |
| Recommendations and API errors | Deterministic tests cover pickup/return ranking, unsupported horizons, closed/stale/no-nearby stations, 404/422/503 responses and typed empty results. |
| Streamlit | Dashboard contract/view-model tests passed; the rebuilt app rendered genuine API records in both ride-planner and monitoring views. |

Synthetic fixtures are used only in automated tests. No invalid event was injected into the
production Kafka topics, no upstream outage was induced, and no fake production observation
or metric was inserted.

## Genuine end-to-end result

The bounded Spark processor consumed collector-produced Kafka messages into durable accepted
Parquet, then the persistence job upserted them into PostgreSQL. One exact retained lineage
sample was:

- event `d62d0249-9c24-5da0-9e12-7e146f5a373e`, station `93`
- GBFS source report `2026-09-30T02:29:17.010Z`; collector ingestion
  `2026-09-30T02:29:36.978367Z`
- Kafka topic `metrobike.station-observations`, partition 1, offset 5905
- PostgreSQL persistence `2026-09-30T02:30:29.817695Z`
- observed inventory: 0 bikes, 11 docks

The first Spark catch-up retained 13,614 accepted rows and zero quarantined production rows.
Its final non-empty micro-batch reported 479 input rows at 350.7 processed rows/second; full
container startup plus catch-up took 44.27 seconds. PostgreSQL persistence added 13,444 new
receipts in two batches and took 30.04 seconds. A restarted processor then consumed only 91
observations collected after the checkpoint, and persistence added exactly 91 receipts.

At the final database audit there were 86 stations, 13,805 genuine availability rows,
13,705 streaming receipts and 13,705 distinct non-null stream event IDs, with zero duplicate
event-ID groups. The other 100 availability rows are the original Milestone 4 SQLite import.
PostgreSQL also retained 600 genuine historical trips. The independent collector continued
to 641 source snapshots and 14,204 normalized change observations, with zero pending and zero
failed Kafka outbox rows. Because Spark is deliberately a bounded/on-demand service, the
dashboard truthfully became stale again as collection continued after the catch-up.

## Features and model evidence

Dataset `88e27830-bff1-5ad0-8896-766ac93ad1b7` contained 13,805 feature rows. Available
labels were 11,912 / 9,583 / 8,351 / 7,151 / 6,471 for 30 / 60 / 90 / 120 / 180 minutes.
Chronological persistence-baseline holdout results were:

| Horizon | Test rows | Bikes MAE / RMSE | Docks MAE / RMSE |
| ---: | ---: | ---: | ---: |
| 30 min | 2,383 | 0.314 / 0.833 | 0.316 / 0.836 |
| 60 min | 1,918 | 0.538 / 1.160 | 0.545 / 1.167 |
| 90 min | 1,671 | 0.755 / 1.494 | 0.770 / 1.509 |
| 120 min | 1,431 | 0.857 / 1.512 | 0.901 / 1.569 |
| 180 min | 1,295 | 1.259 / 1.944 | 1.314 / 2.003 |

XGBoost was not trained. Every horizon failed the genuine-history gate
`training_origin_span_requires_168_hours`, so there is no model artifact, model version or
manufactured learned-model score. The API and Streamlit continued to label the published
estimates as persistence baselines.

## HTTP benchmark

The read-only benchmark made 20 sequential requests per endpoint from the API container on
the Compose network. All responses were HTTP 200.

| Boundary | Mean | p95 | Maximum |
| --- | ---: | ---: | ---: |
| `/health` | 25.3 ms | 44.5 ms | 53.5 ms |
| `/stations?limit=200` | 64.3 ms | 100.9 ms | 167.1 ms |
| `/forecasts?horizon_minutes=30` | 47.7 ms | 99.9 ms | 101.6 ms |
| pickup recommendations | 52.1 ms | 52.9 ms | 57.4 ms |
| `/models/metrics` | 20.7 ms | 21.8 ms | 21.9 ms |
| `/pipelines/status` | 23.9 ms | 24.3 ms | 24.4 ms |
| `/monitoring` | 207.8 ms | 267.7 ms | 282.7 ms |
| Streamlit health | 40.7 ms | 43.1 ms | 43.5 ms |

One separate genuine three-document GBFS fetch/normalization took 333.6 ms and reported the
source's 30-second TTL. These latency samples include a warm local Docker stack and are not
load-test or concurrency results.

## Reproduce

Preserve all named volumes. Never add `-v` to a routine stop or teardown command.

```sh
# Host tests (load POSTGRES_PASSWORD from the ignored .env without printing it)
set -a
source .env
export POSTGRES_TEST_URL="postgresql+psycopg://metrobike:${POSTGRES_PASSWORD}@localhost:5432/metrobike"
.venv/bin/python -m pytest
.venv/bin/python -m ruff check .

# Live bounded processing and restart checks
docker compose --profile streaming --profile processing run --rm --no-deps spark \
  /app/src/metrobike_intelligence/streaming/spark_job.py --available-now
docker compose --profile streaming --profile processing run --rm --no-deps spark-persist \
  /app/src/metrobike_intelligence/streaming/persistence_job.py --available-now
docker compose --profile streaming --profile processing run --rm --no-deps spark \
  /app/spark_checks.py
docker compose --profile streaming --profile processing run --rm --no-deps spark-persist \
  /app/spark_persistence_checks.py

# Genuine features, evaluation and training sufficiency gate
docker compose --profile features run --rm feature-build
docker compose --profile features run --rm baseline-evaluate
docker compose --profile features run --rm xgboost-train

# Local HTTP/GBFS benchmark
docker compose --profile api --profile dashboard up -d --build api dashboard
docker compose exec -T api python -m metrobike_intelligence.benchmark \
  --api-url http://localhost:8000 --dashboard-url http://dashboard:8501 --samples 20
```

## Remaining limitations

- Spark processing/persistence is checkpointed and restartable but remains bounded/on-demand;
  it is not an always-running service, so PostgreSQL may lag the independent collector.
- Kafka is a resource-bounded single-node development broker and provides no node-level high
  availability. End-to-end delivery is at-least-once with event-ID idempotence, not a claim of
  exactly-once behavior.
- Source downtime is covered through deterministic HTTP failure fixtures. Deliberately
  disrupting the genuine public GBFS service would be unsafe and was not attempted.
- XGBoost remains blocked only by insufficient elapsed genuine history. Persistence is the
  sole production forecast source until the 168-hour training-origin requirement is met.
