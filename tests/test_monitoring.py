import os
import sqlite3
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

from metrobike_intelligence.api import monitoring
from metrobike_intelligence.api.monitoring import (
    APILatencyTracker,
    correlate_kafka_delivery,
    database_monitoring,
    model_monitoring,
    probe_collector,
    probe_kafka,
    probe_spark_state,
)
from metrobike_intelligence.collector.storage import SQLiteObservationStore


def test_latency_tracker_reports_measured_route_windows() -> None:
    tracker = APILatencyTracker(max_samples=3)

    assert tracker.snapshot()["state"] == "unavailable"
    tracker.observe("/health", 200, 10.0)
    tracker.observe("/health", 503, 20.0)
    tracker.observe("/stations", 200, 5.0)

    snapshot = tracker.snapshot()
    assert snapshot["state"] == "available"
    assert snapshot["sample_count"] == 3
    assert snapshot["error_count"] == 1
    assert snapshot["p95_ms"] == 20.0
    assert snapshot["routes"][0] == {
        "route": "/health",
        "sample_count": 2,
        "error_count": 1,
        "mean_ms": 15.0,
        "p95_ms": 20.0,
        "max_ms": 20.0,
    }


def test_collector_probe_reports_real_durable_counts_and_staleness(tmp_path: Path) -> None:
    database_path = tmp_path / "collector.sqlite3"
    with SQLiteObservationStore(database_path):
        pass
    now = datetime(2026, 9, 29, 12, 0, tzinfo=UTC)
    source = now - timedelta(seconds=30)
    with sqlite3.connect(database_path) as connection:
        raw_id = connection.execute(
            """
            INSERT INTO raw_snapshots (
                source_status_updated_at,source_information_updated_at,
                source_discovery_updated_at,ingested_at,discovery_json,
                station_information_json,station_status_json
            ) VALUES (?,?,?,?,?,?,?) RETURNING id
            """,
            (
                source.isoformat(),
                source.isoformat(),
                source.isoformat(),
                source.isoformat(),
                "{}",
                "{}",
                "{}",
            ),
        ).fetchone()[0]
        connection.execute(
            """INSERT INTO stations (
                   station_id,name,latitude,longitude,updated_at
               ) VALUES ('s1','Station',30.2,-97.7,?)""",
            (source.isoformat(),),
        )
        connection.execute(
            """INSERT INTO station_observations (
                   raw_snapshot_id,station_id,source_reported_at,source_status_updated_at,
                   ingested_at,bikes_available,bikes_disabled,docks_available,docks_disabled,
                   is_installed,is_renting,is_returning
               ) VALUES (?,'s1',?,?,?,3,0,7,0,1,1,1)""",
            (raw_id, source.isoformat(), source.isoformat(), source.isoformat()),
        )
        connection.execute(
            """INSERT INTO snapshot_quality_metrics
               (raw_snapshot_id,metric_name,metric_count,recorded_at)
               VALUES (?,'rejected_missing_field',2,?)""",
            (raw_id, source.isoformat()),
        )
        connection.execute(
            """INSERT INTO quarantined_records (
                   raw_snapshot_id,record_type,station_id,source_reported_at,
                   error_codes_json,error_details_json,quarantined_at
               ) VALUES (?,'station_availability','bad',?,'[]','[]',?)""",
            (raw_id, source.isoformat(), source.isoformat()),
        )

    available = probe_collector(str(database_path), now=now)
    stale = probe_collector(str(database_path), now=now + timedelta(minutes=4))

    assert available["state"] == "available"
    assert available["collection_cycles"] == 1
    assert available["station_count"] == 1
    assert available["observation_count"] == 1
    assert available["validation_failure_count"] == 1
    assert available["validation_failure_counts"] == {"rejected_missing_field": 2}
    assert available["failed_kafka_events"] == 0
    assert stale["state"] == "stale"
    assert probe_collector(None, now=now)["state"] == "unavailable"


def test_kafka_probe_reads_topic_watermarks_without_committing(monkeypatch) -> None:
    instances = []

    class FakeConsumer:
        def __init__(self, config):
            self.config = config
            self.closed = False
            instances.append(self)

        def list_topics(self, *, topic, timeout):
            partitions = {0: object(), 1: object()}
            return SimpleNamespace(
                topics={topic: SimpleNamespace(error=None, partitions=partitions)}
            )

        def get_watermark_offsets(self, topic_partition, *, timeout, cached):
            return (2, 12) if topic_partition.partition == 0 else (0, 5)

        def close(self):
            self.closed = True

    monkeypatch.setattr(monitoring, "Consumer", FakeConsumer)

    result = probe_kafka("kafka:29092", topic="station.observations.v1")

    assert result["state"] == "available"
    assert result["partition_count"] == 2
    assert result["message_count"] == 15
    assert result["partition_end_offsets"] == {"0": 12, "1": 5}
    assert instances[0].config["enable.auto.commit"] is False
    assert instances[0].closed


def test_kafka_delivery_failures_override_broker_reachability() -> None:
    broker = {
        "state": "available",
        "reason": "broker reachable",
        "topic": "metrobike.station-observations",
        "partition_count": 3,
        "message_count": 12,
        "partition_end_offsets": {"0": 12},
    }
    collector = {
        "pending_kafka_events": 7,
        "failed_kafka_events": 5,
        "oldest_pending_kafka_at": "2026-09-29T12:00:00+00:00",
    }

    result = correlate_kafka_delivery(broker, collector)

    assert result["state"] == "stale"
    assert result["pending_collector_events"] == 7
    assert result["failed_collector_events"] == 5
    assert "broker is reachable" in result["reason"]


def test_spark_probe_distinguishes_available_stale_and_unavailable(tmp_path: Path) -> None:
    now = datetime.now(UTC)
    facts = _database_facts(now)
    state_path = tmp_path / "spark-state"
    checkpoint = state_path / "checkpoints" / "accepted" / "offsets" / "1"
    checkpoint.parent.mkdir(parents=True)
    checkpoint.write_text("checkpoint")
    parquet = state_path / "parquet" / "accepted" / "part-1.parquet"
    parquet.parent.mkdir(parents=True)
    parquet.write_bytes(b"")

    current = probe_spark_state(str(state_path), database_facts=facts, now=now)
    old = (now - timedelta(minutes=5)).timestamp()
    os.utime(checkpoint, (old, old))
    stale = probe_spark_state(str(state_path), database_facts=facts, now=now)

    assert current["state"] == "available"
    assert current["accepted_parquet_files"] == 1
    assert current["checkpoint_file_count"] == 1
    assert stale["state"] == "stale"
    assert probe_spark_state(None, database_facts=facts, now=now)["state"] == "unavailable"


def test_database_and_model_states_are_explicit() -> None:
    now = datetime(2026, 9, 29, 12, 0, tzinfo=UTC)
    facts = _database_facts(now)
    collector = {"latest_source_at": (now - timedelta(seconds=15)).isoformat()}

    current = database_monitoring(facts, collector=collector, now=now)
    assert current["state"] == "available"
    facts["latest_source_observation_at"] = now - timedelta(minutes=20)
    lagging = database_monitoring(facts, collector=collector, now=now)
    assert lagging["state"] == "stale"

    facts["latest_xgboost_training_status"] = "insufficient_data"
    facts["xgboost_model_count"] = 0
    assert model_monitoring(facts)["state"] == "insufficient_history"
    facts["xgboost_model_count"] = 1
    assert model_monitoring(facts)["state"] == "available"


def _database_facts(now: datetime) -> dict:
    return {
        "station_count": 1,
        "station_states": {"available": 1, "stale": 0, "unavailable": 0},
        "observation_count": 10,
        "streaming_receipt_count": 10,
        "latest_source_observation_at": now - timedelta(seconds=30),
        "latest_ingested_at": now - timedelta(seconds=25),
        "latest_database_write_at": now - timedelta(seconds=20),
        "registered_model_count": 1,
        "xgboost_model_count": 0,
        "forecast_count": 5,
        "latest_model_name": "station-availability-persistence",
        "latest_model_version": "persistence-v1",
        "latest_model_algorithm": "persistence",
        "latest_xgboost_training_status": None,
        "latest_xgboost_completed_at": None,
    }
