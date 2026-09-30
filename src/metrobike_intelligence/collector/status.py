"""Report durable collector health from its SQLite source store."""

from __future__ import annotations

import argparse
import json
import sqlite3
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path


@dataclass(frozen=True)
class CollectorStatus:
    healthy: bool
    integrity: str
    source_snapshots: int
    observations: int
    stations: int
    quarantined_records: int
    pending_kafka_events: int
    failed_kafka_events: int
    oldest_pending_kafka_at: str | None
    latest_snapshot_source: str | None
    latest_observation_source: str | None
    latest_ingested_at: str | None
    latest_ingestion_age_seconds: int | None
    quality_counts: dict[str, int]
    latest_cycle_quality_counts: dict[str, int]


def read_collector_status(
    database_path: str | Path,
    *,
    max_age_seconds: int = 180,
    now: datetime | None = None,
) -> CollectorStatus:
    """Read counts and freshness without modifying the collector database."""
    if max_age_seconds <= 0:
        raise ValueError("max_age_seconds must be positive")
    path = Path(database_path).resolve()
    connection = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=5)
    try:
        connection.execute("PRAGMA query_only = ON")
        integrity = connection.execute("PRAGMA quick_check").fetchone()[0]
        source_snapshots, latest_snapshot, latest_ingested = connection.execute(
            """
            SELECT count(*),max(source_status_updated_at),max(ingested_at)
            FROM raw_snapshots
            """
        ).fetchone()
        observations, stations, latest_observation = connection.execute(
            """
            SELECT count(*),count(DISTINCT station_id),max(source_reported_at)
            FROM station_observations
            """
        ).fetchone()
        quarantined = connection.execute("SELECT count(*) FROM quarantined_records").fetchone()[0]
        pending, failed, oldest_pending = connection.execute(
            """SELECT count(*),
                      sum(CASE WHEN attempt_count > 0 OR last_error IS NOT NULL THEN 1 ELSE 0 END),
                      min(created_at)
               FROM kafka_outbox WHERE published_at IS NULL"""
        ).fetchone()
        quality_counts = {
            str(name): int(count)
            for name, count in connection.execute(
                """SELECT metric_name,sum(metric_count)
                   FROM snapshot_quality_metrics GROUP BY metric_name"""
            ).fetchall()
        }
        latest_cycle_quality_counts = {
            str(name): int(count)
            for name, count in connection.execute(
                """SELECT metric_name,metric_count FROM snapshot_quality_metrics
                   WHERE raw_snapshot_id=(SELECT max(id) FROM raw_snapshots)"""
            ).fetchall()
        }
    finally:
        connection.close()

    age = None
    if latest_ingested is not None:
        observed = datetime.fromisoformat(latest_ingested).astimezone(UTC)
        current = (now or datetime.now(UTC)).astimezone(UTC)
        age = max(0, int((current - observed).total_seconds()))
    healthy = integrity == "ok" and age is not None and age <= max_age_seconds
    return CollectorStatus(
        healthy=healthy,
        integrity=integrity,
        source_snapshots=int(source_snapshots),
        observations=int(observations),
        stations=int(stations),
        quarantined_records=int(quarantined),
        pending_kafka_events=int(pending),
        failed_kafka_events=int(failed or 0),
        oldest_pending_kafka_at=oldest_pending,
        latest_snapshot_source=latest_snapshot,
        latest_observation_source=latest_observation,
        latest_ingested_at=latest_ingested,
        latest_ingestion_age_seconds=age,
        quality_counts=quality_counts,
        latest_cycle_quality_counts=latest_cycle_quality_counts,
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", type=Path, required=True)
    parser.add_argument("--max-age-seconds", type=int, default=180)
    args = parser.parse_args()
    status = read_collector_status(
        args.database,
        max_age_seconds=args.max_age_seconds,
    )
    print(json.dumps(asdict(status), sort_keys=True))
    if not status.healthy:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
