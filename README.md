# Austin MetroBike Intelligence

[![CI](https://github.com/rohithchad/austin-metrobike-intelligence/actions/workflows/ci.yml/badge.svg)](https://github.com/rohithchad/austin-metrobike-intelligence/actions/workflows/ci.yml)

An end-to-end, locally deployable data platform for answering a practical question: **where
should an Austin MetroBike rider walk now to find a bike—or an open dock—when they arrive?**

The system collects the genuine Austin GBFS feed, preserves every accepted observation
before attempting delivery, validates and streams events through Kafka and Spark, serves
curated PostgreSQL data through FastAPI, and renders a location-aware Streamlit map. It also
builds leak-free multi-horizon forecasting datasets and evaluates honest baselines.

> **Current truth (verified 2026-09-30):** the live collector, Spark transformation job, and
> PostgreSQL persistence job run continuously under Docker Compose with durable checkpoints
> and automatic restart. Persistence baselines are evaluated and served. XGBoost code is
> complete, but no production model was trained
> because the genuine training-origin span was below the required 168 hours. The UI marks
> stale data and suppresses unsafe recommendations instead of inventing current predictions.

## What is implemented

- [x] Live GBFS 3.0 discovery and schema-aware normalization for 86 Austin stations
- [x] Restart-safe collector with raw documents, normalized observations, quarantine records,
  deduplication, SQLite WAL storage, and a transactional Kafka outbox
- [x] Single-node KRaft Kafka with internal/external listeners, persistent topic storage, and
  explicit topics for valid and invalid events
- [x] PySpark Structured Streaming parsing, validation, event-time watermarks, deduplication,
  checkpoints, accepted/quarantine Parquet, and restart tests
- [x] Idempotent PostgreSQL persistence with migrations, constraints, indexes, analytics views,
  pipeline runs, quality metrics, forecasts, and model versions
- [x] Incremental ingestion of genuine official Austin MetroBike trip records with provenance
  and explicit station-match outcomes
- [x] Leak-free 30/60/90/120/180-minute features and chronological baseline evaluation
- [x] Versioned multi-horizon XGBoost training/inference pipeline with a genuine-history gate
- [x] Distance-, walking-time-, inventory-, freshness-, status-, and risk-aware recommendations
- [x] Typed FastAPI endpoints, OpenAPI documentation, latency instrumentation, and monitoring
- [x] Streamlit ride planner and pipeline-monitoring views backed only by the API
- [x] Recovery/integration tests, reproducible benchmarks, and GitHub Actions CI
- [x] Continuously supervised Spark transformation and PostgreSQL persistence services
- [ ] A trained, validated production XGBoost model
- [ ] Multi-node resilience, cloud deployment, authentication, and production observability

## Architecture

```mermaid
flowchart LR
    GBFS[Austin GBFS 3.0] --> C[Python collector]
    C --> S[(SQLite raw + normalized history)]
    C --> O[(Transactional outbox)]
    O --> K[Kafka KRaft]
    K --> SP[PySpark Structured Streaming]
    SP --> PQ[(Accepted + quarantine Parquet)]
    SP --> PG[(PostgreSQL)]
    TRIP[Austin open-data trips] --> PG
    PG --> FE[Leak-free feature builder]
    FE --> B[Persistence / rolling / same-hour baselines]
    FE --> X[XGBoost training gate]
    B --> PG
    X --> PG
    PG --> API[FastAPI + OpenAPI]
    API --> UI[Streamlit map + monitoring]
```

The collector is deliberately independent of Kafka, Spark, PostgreSQL, training, and the UI.
It commits source data and an outbox record atomically; a Kafka outage delays delivery but
does not discard the observation. Downstream delivery is **at least once**. Stable event IDs,
Kafka-coordinate uniqueness, and PostgreSQL upserts make replay idempotent, but this project
does not claim end-to-end exactly-once semantics.

## Technical stack

| Layer | Implementation |
| --- | --- |
| Source | Austin MetroBike GBFS 3.0; Austin open-data dataset `tyfh-5r8s` |
| Collection | Python 3.11–3.13, HTTPX, Pydantic, SQLite WAL |
| Streaming | Apache Kafka 3.9.0 KRaft; PySpark 3.5.3 / Scala 2.12 |
| Storage | PostgreSQL 16, Parquet, SQLAlchemy, Psycopg 3 |
| Forecasting | Pandas, PyArrow, XGBoost 2.x–3.x |
| Serving | FastAPI, Uvicorn, strict Pydantic schemas, OpenAPI |
| Product | Streamlit, PyDeck |
| Quality | Pytest, Ruff, Docker Compose, GitHub Actions |

The Compose limits are designed for a practical Intel Mac: Kafka uses 1 CPU and 1 GB,
each Spark service uses 2 CPUs and 2 GB, the API uses 0.5 CPU and 512 MB, and Streamlit
uses 1 CPU and 1 GB. Allocate at least 7 GB to Docker Desktop for the continuous full stack.

## Product screenshot

The screenshot below is from the genuine Compose application—not a mocked design. It
preserves the actual stale-data state and labels the stored forecasts as baselines.

![Austin MetroBike ride planner showing genuine station records](docs/images/milestone-17-dashboard.png)

The same application includes a **Pipeline monitoring** view for collector counts,
validation failures, Kafka watermarks, Spark checkpoint evidence, PostgreSQL lag, model
state, stored metrics, and restart-scoped API latency.

## Quick start

Prerequisites: Docker Desktop with Compose v2, Git, and optionally Python 3.11–3.13 for host
development. The first Spark run downloads Maven artifacts into a persistent cache.

```sh
git clone https://github.com/rohithchad/austin-metrobike-intelligence.git
cd austin-metrobike-intelligence
cp .env.example .env
# Edit .env and replace POSTGRES_PASSWORD with a local-only secret.

# Start durable infrastructure first.
docker compose --profile streaming up -d --wait postgres kafka
docker compose --profile database run --rm migrate
docker compose --profile streaming run --rm kafka-init

# Start continuous Spark transformation and PostgreSQL persistence.
docker compose --profile streaming --profile processing \
  up -d --build spark spark-persist

# Start exactly one collector plus the API and UI.
docker compose --profile collector --profile api --profile dashboard \
  up -d --build --wait collector api dashboard
```

Open:

- Streamlit: <http://localhost:8501>
- FastAPI docs: <http://localhost:8000/docs>
- OpenAPI JSON: <http://localhost:8000/openapi.json>

Verify the running deployment:

```sh
docker compose --profile streaming --profile collector --profile api --profile dashboard ps
docker compose exec -T collector python -m metrobike_intelligence.collector.status \
  --database /var/lib/metrobike/observations.sqlite3 --max-age-seconds 180
curl -fsS http://localhost:8000/health
curl -fsS http://localhost:8000/monitoring | python -m json.tool
curl -fsS http://localhost:8501/_stcore/health
```

Stop services without deleting history:

```sh
docker compose stop dashboard api spark-persist spark collector kafka postgres
```

Never add `-v` to a routine `docker compose down`: that option deletes the named volumes.
Do not run a host collector against the same database while the Compose collector is active.

## Streaming, features, and forecasting

Spark transformation and PostgreSQL persistence run continuously in the background with
30-second triggers, durable checkpoints, and `restart: unless-stopped`:

```sh
docker compose --profile streaming --profile processing \
  up -d --build spark spark-persist
docker compose --profile streaming --profile processing ps spark spark-persist
docker compose --profile streaming --profile processing \
  logs --tail=100 --no-color spark spark-persist
```

For a stopped continuous stack, the same checkpointed jobs can still perform a bounded
maintenance catch-up:

```sh
docker compose --profile streaming --profile processing run --rm --no-deps spark \
  /app/src/metrobike_intelligence/streaming/spark_job.py --available-now
docker compose --profile streaming --profile processing run --rm --no-deps spark-persist \
  /app/src/metrobike_intelligence/streaming/persistence_job.py --available-now
```

Build a new genuine dataset, evaluate baselines, and run the XGBoost sufficiency gate:

```sh
docker compose --profile features run --rm feature-build
docker compose --profile features run --rm baseline-evaluate
docker compose --profile features run --rm xgboost-train
```

The feature builder uses only facts available at forecast creation time: station identity,
capacity, current inventory, calendar fields, as-of lags, rolling statistics, inventory
change rates, operational flags, and compatible historical-trip aggregates. Labels match
the first valid observation near +30/+60/+90/+120/+180 minutes within a defined tolerance;
gaps, closures, missing futures, and capacity changes are excluded or marked unavailable.
Splits are chronological—60% train, 20% validation, 20% test—rather than random.

Predictions are bounded to `[0, capacity]`; predicted docks remain consistent with capacity.
Shortage risk is a documented bounded estimate derived from predicted inventory and
validation residual scale. The serving layer prefers a fresh XGBoost forecast, then a fresh
persistence baseline, and otherwise exposes an observed-only or unavailable state.

## Recommendations

Pickup and return recommendations compute Haversine distance from the rider, estimate
walking time at 4.8 km/h, map arrival time to the supported forecast horizon, and filter
closed, unavailable, stale, too-distant, or unsupported stations. Eligible stations are
ranked with fixed weights for distance (49%), shortage/full risk (26%), inventory margin
(18%), and freshness (7%). In the dashboard, double-click anywhere on the map to place the
starting-point pin, or use a preset/custom coordinate; recommendations remain hidden until a
starting point exists. The API returns at most three stations with the distance,
estimated walk, forecast lineage, predicted arrival inventory, risk, and plain-language
ranking explanation. When genuine inventory is stale, it returns an explicit empty result.

## Database design

Versioned migrations create the following durable model:

| Relation | Purpose and important guarantees |
| --- | --- |
| `stations` | Stable GBFS station identity, coordinates, capacity, names, and source times |
| `availability_snapshots` | Raw source/ingestion envelopes and provenance |
| `station_availability` | Normalized inventory and flags; unique logical event identity |
| `streaming_receipts` | Kafka topic/partition/offset and event-ID replay evidence |
| `historical_trips` | Official trip records, source row identity, station matching outcomes |
| `pipeline_runs` | Stage status, counts, timestamps, and JSON details |
| `quality_metrics` | Accepted/rejected counts and investigation details |
| `feature_datasets` / `forecast_features` | Reproducible datasets and multi-horizon labels |
| `model_versions` / `model_evaluations` | Algorithms, versions, splits, metrics, insufficiency states |
| `forecasts` | Bounded station/horizon predictions, lineage, risks, and creation times |

Foreign keys preserve lineage, uniqueness constraints make imports/replays idempotent, and
indexes support station/time, current-state, pipeline, and model-serving queries. Analytics
views distinguish observed inventory from derived trip statistics and expose current state,
hourly patterns, empty/full periods, utilization indicators, freshness, and trip trends.
See [ARCHITECTURE.md](ARCHITECTURE.md) for the full boundaries and guarantees.

## Verified genuine data and measurements

These are snapshots of one local Intel Mac deployment, not promises about future runs.

### Deployment audit — 2026-09-30 03:44 UTC

| Evidence | Verified value |
| --- | ---: |
| Live GBFS stations | 86 |
| Collector source snapshots / cycles | 688 |
| Collector normalized change observations | 15,507 |
| Collector quarantine records | 43,589 |
| Collector Kafka pending / failed | 0 / 0 |
| Kafka retained station messages | 15,401 |
| PostgreSQL station observations | 13,805 |
| PostgreSQL streaming receipts | 13,705 |
| Genuine historical trips ingested | 600 |
| Feature rows in the evaluated dataset | 13,805 |
| Stored forecasts | 860, all persistence baseline publications |
| Registered XGBoost versions | 0 |

The stack was stopped at the Docker engine boundary and started again with the documented
Compose command. PostgreSQL retained 13,805 observations, 13,705 receipts, 600 trips, and
860 forecasts. The collector retained its SQLite history, resumed polling, advanced through
multiple genuine 30-second source intervals, and drained 412 pending events to zero. Kafka,
PostgreSQL, collector, API, and Streamlit all returned to Docker `healthy` state. The named
volumes are `postgres-data`, `collector-data`, `kafka-data`, `spark-state`, `spark-ivy`,
and `model-artifacts` (with the Compose project prefix on disk).

### Forecast evaluation

Dataset `88e27830-bff1-5ad0-8896-766ac93ad1b7` produced label coverage of 11,912 / 9,583 /
8,351 / 7,151 / 6,471 rows at 30 / 60 / 90 / 120 / 180 minutes. Chronological test results
for the persistence baseline were:

| Horizon | Test rows | Bikes MAE / RMSE | Docks MAE / RMSE |
| ---: | ---: | ---: | ---: |
| 30 min | 2,383 | 0.314 / 0.833 | 0.316 / 0.836 |
| 60 min | 1,918 | 0.538 / 1.160 | 0.545 / 1.167 |
| 90 min | 1,671 | 0.755 / 1.494 | 0.770 / 1.509 |
| 120 min | 1,431 | 0.857 / 1.512 | 0.901 / 1.569 |
| 180 min | 1,295 | 1.259 / 1.944 | 1.314 / 2.003 |

Historical same-hour baselines remained insufficient because too few predictions met their
support requirement. XGBoost remained `insufficient_data` at every horizon because genuine
training origins covered less than 168 hours. There are no learned-model metrics or model
artifacts to report.

### Integration and latency benchmark

The first genuine Spark catch-up retained 13,614 accepted and zero quarantined production
rows. Its last non-empty batch processed 479 inputs at 350.7 rows/second; container startup
plus catch-up took 44.27 seconds. PostgreSQL persistence inserted 13,444 new receipts in
30.04 seconds. A restart consumed only 91 new events and persisted exactly 91 receipts;
the final database had zero duplicate event-ID groups.

Twenty sequential warm-local requests to every application boundary returned HTTP 200.
Measured p95 was 44.5 ms for health, 100.9 ms for station listing, 99.9 ms for forecasts,
52.9 ms for recommendations, 21.8 ms for model metrics, 24.3 ms for pipeline status,
267.7 ms for monitoring, and 43.1 ms for Streamlit health. A genuine three-document GBFS
fetch and normalization took 333.6 ms. These are one-run diagnostics, not load-test capacity
or service-level objectives. Full evidence is in
[docs/INTEGRATION_TESTING.md](docs/INTEGRATION_TESTING.md).

## Development and CI

```sh
python3 -m venv .venv
.venv/bin/python -m pip install -e ".[dev,pipeline,dashboard]"

set -a
source .env
export POSTGRES_TEST_URL="postgresql+psycopg://metrobike:${POSTGRES_PASSWORD}@localhost:5432/metrobike"
.venv/bin/python -m pytest
.venv/bin/python -m ruff check .
.venv/bin/python -m compileall -q src tests
```

`.github/workflows/ci.yml` repeats the full suite on pushes and pull requests to `main` with
Python 3.12 and PostgreSQL 16. It also validates all Compose profiles and rejects tracked
`.env` files, generated datasets/model artifacts, files over 5 MiB, and common credential
patterns. CI uses an ephemeral, explicitly non-production database password.

## Monitoring and operations

```sh
# Collector durability and freshness
docker compose exec -T collector python -m metrobike_intelligence.collector.status \
  --database /var/lib/metrobike/observations.sqlite3 --max-age-seconds 180

# API aggregate and process-local latency window
curl -fsS http://localhost:8000/monitoring | python -m json.tool

# Logs without interrupting collection
docker compose logs --tail=100 --no-color collector kafka api dashboard

# Reproducible read-only benchmark
docker compose exec -T api python -m metrobike_intelligence.benchmark \
  --api-url http://localhost:8000 --dashboard-url http://dashboard:8501 --samples 20
```

`available`, `stale`, `unavailable`, and `insufficient_history` are separate states. Docker
container health does not prove the full data path is current. Kafka counts are retained
watermarks, Spark activity is inferred from durable checkpoints, and API latency is an
in-memory 2,000-request window that resets with the process.

## Troubleshooting

**Compose says `POSTGRES_PASSWORD` is required.** Copy `.env.example` to ignored `.env` and
replace the placeholder. Containers use `postgres:5432`; only host commands use `localhost`.

**The collector is missing.** It is an optional profile. Start one instance with
`docker compose --profile collector up -d --build collector`, then use the status command
above. `restart: unless-stopped` restores it after Docker becomes available.

**Kafka is reachable by TCP but protocol requests time out.** Check
`docker compose logs kafka` and try `docker compose --profile streaming restart kafka`. If
Docker Desktop does not receive the container exit event, restart Docker Desktop itself,
then repeat the normal `up -d --wait` commands. Named volumes survive an ordinary engine
restart; do not use `down -v`.

**PostgreSQL is stale while the collector is fresh.** Verify both continuous services with
`docker compose --profile streaming --profile processing ps spark spark-persist` and inspect
their logs. Restore them with
`docker compose --profile streaming --profile processing up -d spark spark-persist`.
They resume from durable checkpoints; do not run bounded maintenance commands concurrently
with these services.

**The map shows no recommendations.** Inspect `/monitoring`. Closed, unavailable, stale,
too-distant, or unsupported-horizon stations are intentionally excluded. The application
does not silently fall back to fabricated inventory.

**First Spark startup is slow or fails offline.** The Kafka connector is resolved from Maven
on first use and cached in `spark-ivy`. Restore network access and rerun; later starts reuse
the cache.

**Port 5432, 8000, 8501, or 9092 is busy.** Stop the conflicting process or override the API
and Streamlit host ports in `.env`. Kafka/PostgreSQL host mappings are intentionally fixed for
the local development contract.

## Security, provenance, and repository hygiene

The repository is private. `.env`, collected observations, database files, Parquet output,
Docker volumes, caches, and model artifacts are ignored and untracked. `.env.example`
contains only placeholders. The Milestone 20 audit found no tracked credential pattern, no
tracked generated dataset/model artifact, and no tracked file over 5 MiB. The public source
URLs and genuine aggregate measurements are documentation, not secrets.

The trip dataset contains millions of official source rows, but this repository ingested and
verified a **600-row genuine sample**; it does not claim to have loaded the entire dataset.
GBFS availability and historical trips have different semantics—trip records are never used
as invented historical inventory labels.

## Portfolio claim audit

These implementation-backed résumé statements are supportable:

- Built a 20-milestone local streaming analytics platform spanning live GBFS ingestion,
  Kafka, Spark, PostgreSQL/Parquet, forecasting, FastAPI, and Streamlit.
- Implemented a restart-safe transactional outbox and idempotent downstream persistence;
  verified recovery, replay, checkpoint restart, and zero duplicate event-ID groups.
- Built leak-free multi-horizon features and chronological baselines on 13,805 genuine
  availability rows, with per-horizon MAE/RMSE and explicit insufficient-data states.
- Shipped a typed API, interactive Austin map, monitoring view, 75-test suite, and CI with
  Compose, credential, artifact, and file-size checks.

The following claims are **not** supported: a production-trained XGBoost model, exactly-once
end-to-end delivery, millions of trips ingested, multi-node/high-availability infrastructure,
cloud deployment, or production SLOs. Continuous Spark is supported only for this supervised
single-machine Compose deployment.

## Repository map and project convention

```text
src/metrobike_intelligence/
  api/          FastAPI routes, schemas, repositories, monitoring
  collector/    GBFS client, validation, SQLite store, outbox producer
  dashboard/    Streamlit ride planner and monitoring UI
  ml/           feature, baseline, XGBoost, inference pipelines
  storage/      migrations, imports, analytics, historical trips
  streaming/    schemas, Spark transforms, persistence jobs
tests/          deterministic unit and PostgreSQL integration tests
docs/           integration evidence and genuine screenshots
```

Every future development session must read `PROJECT_STATUS.md`, complete one meaningful
milestone, run and record its tests, update the status in the same commit, push that commit
to the existing private `origin`, and stop before beginning another milestone. Design
rationale is recorded in [DECISIONS.md](DECISIONS.md); current operational truth and exact
handoff commands are in [PROJECT_STATUS.md](PROJECT_STATUS.md).

## Limitations

- Genuine history was still too short for the 168-hour XGBoost training gate; only persistence
  and rolling-average baselines have evaluated metrics.
- Continuous Spark processing depends on Docker Desktop and local machine resources; after a
  restart or failure, PostgreSQL may be briefly stale while checkpoints catch up.
- Kafka and PostgreSQL are single-node development services; Kafka has replication factor 1.
- Delivery is at least once with idempotent sinks, not exactly once end to end.
- The historical-trip verification is a 600-row incremental sample, not the 2.9-million-row
  upstream dataset.
- Source-outage behavior is verified with deterministic fixtures; the real public service was
  not deliberately disrupted.
- API latency metrics are restart-scoped and benchmarks are sequential warm-local samples.
- There is no authentication, TLS termination, cloud deployment, alert delivery, or
  production backup/restore policy.
