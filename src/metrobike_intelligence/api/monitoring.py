"""Read-only runtime probes and measured API latency for operations monitoring."""

from __future__ import annotations

import math
import os
import sqlite3
import threading
from collections import defaultdict, deque
from datetime import UTC, datetime
from pathlib import Path
from statistics import fmean
from time import perf_counter
from typing import Any
from uuid import uuid4

from confluent_kafka import Consumer, KafkaException, TopicPartition

from metrobike_intelligence.api import repository
from metrobike_intelligence.collector.status import read_collector_status
from metrobike_intelligence.streaming.events import STATION_OBSERVATION_TOPIC

AVAILABLE = "available"
UNAVAILABLE = "unavailable"
STALE = "stale"
INSUFFICIENT_HISTORY = "insufficient_history"


class APILatencyTracker:
    """Keep a bounded, process-local window of actually observed request latency."""

    def __init__(self, *, max_samples: int = 2_000) -> None:
        self.started_at = datetime.now(UTC)
        self._samples: deque[tuple[str, int, float]] = deque(maxlen=max_samples)
        self._lock = threading.Lock()

    def observe(self, route: str, status_code: int, duration_ms: float) -> None:
        with self._lock:
            self._samples.append((route, status_code, max(0.0, duration_ms)))

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            samples = list(self._samples)
        if not samples:
            return {
                "state": UNAVAILABLE,
                "reason": "No API requests have been measured in this process yet.",
                "instrumented_since": self.started_at,
                "sample_count": 0,
                "error_count": 0,
                "mean_ms": None,
                "p95_ms": None,
                "max_ms": None,
                "routes": [],
            }
        grouped: dict[str, list[tuple[int, float]]] = defaultdict(list)
        for route, status_code, duration_ms in samples:
            grouped[route].append((status_code, duration_ms))
        routes = []
        for route, values in sorted(grouped.items()):
            durations = [duration for _, duration in values]
            routes.append(
                {
                    "route": route,
                    "sample_count": len(values),
                    "error_count": sum(status >= 500 for status, _ in values),
                    "mean_ms": _rounded(fmean(durations)),
                    "p95_ms": _rounded(_percentile(durations, 0.95)),
                    "max_ms": _rounded(max(durations)),
                }
            )
        durations = [duration for _, _, duration in samples]
        return {
            "state": AVAILABLE,
            "reason": "Latency is an in-memory rolling window for this API process.",
            "instrumented_since": self.started_at,
            "sample_count": len(samples),
            "error_count": sum(status >= 500 for _, status, _ in samples),
            "mean_ms": _rounded(fmean(durations)),
            "p95_ms": _rounded(_percentile(durations, 0.95)),
            "max_ms": _rounded(max(durations)),
            "routes": routes,
        }


class RequestTimer:
    def __init__(self) -> None:
        self._started = perf_counter()

    @property
    def elapsed_ms(self) -> float:
        return (perf_counter() - self._started) * 1_000


def build_monitoring_snapshot(
    connection,
    latency_tracker: APILatencyTracker,
    *,
    now: datetime | None = None,
) -> dict[str, Any]:
    checked_at = (now or datetime.now(UTC)).astimezone(UTC)
    collector = probe_collector(
        os.getenv("COLLECTOR_DATABASE_PATH"),
        now=checked_at,
    )
    kafka = probe_kafka(
        os.getenv("KAFKA_BOOTSTRAP_SERVERS"),
        topic=STATION_OBSERVATION_TOPIC,
    )
    kafka = correlate_kafka_delivery(kafka, collector)
    database_facts = repository.fetch_monitoring_facts(connection)
    database = database_monitoring(database_facts, collector=collector, now=checked_at)
    spark = probe_spark_state(
        os.getenv("SPARK_STATE_PATH"),
        database_facts=database_facts,
        now=checked_at,
    )
    model = model_monitoring(database_facts)
    states = [collector["state"], kafka["state"], spark["state"], database["state"]]
    if STALE in states:
        overall_state = STALE
    elif UNAVAILABLE in states:
        overall_state = UNAVAILABLE
    elif model["state"] == INSUFFICIENT_HISTORY:
        overall_state = INSUFFICIENT_HISTORY
    else:
        overall_state = AVAILABLE
    return {
        "checked_at": checked_at,
        "overall_state": overall_state,
        "collector": collector,
        "kafka": kafka,
        "spark": spark,
        "database": database,
        "model": model,
        "api_latency": latency_tracker.snapshot(),
    }


def probe_collector(path_value: str | None, *, now: datetime) -> dict[str, Any]:
    if not path_value:
        return _unavailable("Collector database path is not configured.")
    path = Path(path_value)
    if not path.is_file():
        return _unavailable("Collector database is not mounted or does not exist.")
    try:
        status = read_collector_status(path, max_age_seconds=180, now=now)
    except (OSError, RuntimeError, sqlite3.Error) as error:
        return _unavailable(f"Collector status could not be read: {type(error).__name__}.")
    rejected_counts = {
        name: count for name, count in status.quality_counts.items() if name.startswith("rejected_")
    }
    state = AVAILABLE if status.healthy else STALE
    reason = (
        "Collector storage is valid and a cycle completed within 180 seconds."
        if status.healthy
        else "Collector storage exists, but its latest ingestion is older than 180 seconds."
    )
    return {
        "state": state,
        "reason": reason,
        "integrity": status.integrity,
        "collection_cycles": status.source_snapshots,
        "station_count": status.stations,
        "observation_count": status.observations,
        "validation_failure_count": status.quarantined_records,
        "validation_failure_counts": rejected_counts,
        "latest_cycle_quality_counts": status.latest_cycle_quality_counts,
        "pending_kafka_events": status.pending_kafka_events,
        "failed_kafka_events": status.failed_kafka_events,
        "oldest_pending_kafka_at": status.oldest_pending_kafka_at,
        "latest_collection_at": status.latest_ingested_at,
        "latest_source_at": status.latest_snapshot_source,
        "freshness_seconds": status.latest_ingestion_age_seconds,
    }


def probe_kafka(
    bootstrap_servers: str | None,
    *,
    topic: str,
    timeout_seconds: float = 1.5,
) -> dict[str, Any]:
    if not bootstrap_servers:
        return {
            **_unavailable("Kafka bootstrap servers are not configured."),
            "topic": topic,
            "partition_count": None,
            "message_count": None,
            "partition_end_offsets": {},
        }
    consumer = None
    try:
        consumer = Consumer(
            {
                "bootstrap.servers": bootstrap_servers,
                "group.id": f"metrobike-monitor-{uuid4()}",
                "enable.auto.commit": False,
                "socket.timeout.ms": int(timeout_seconds * 1_000),
            }
        )
        metadata = consumer.list_topics(topic=topic, timeout=timeout_seconds)
        topic_metadata = metadata.topics.get(topic)
        if topic_metadata is None or topic_metadata.error is not None:
            return {
                **_unavailable(f"Kafka topic {topic!r} is unavailable."),
                "topic": topic,
                "partition_count": 0,
                "message_count": None,
                "partition_end_offsets": {},
            }
        offsets = {}
        total = 0
        for partition_id in sorted(topic_metadata.partitions):
            low, high = consumer.get_watermark_offsets(
                TopicPartition(topic, partition_id),
                timeout=timeout_seconds,
                cached=False,
            )
            offsets[str(partition_id)] = high
            total += max(0, high - low)
        return {
            "state": AVAILABLE,
            "reason": "Broker metadata and partition watermarks were read successfully.",
            "topic": topic,
            "partition_count": len(offsets),
            "message_count": total,
            "partition_end_offsets": offsets,
        }
    except (KafkaException, RuntimeError) as error:
        return {
            **_unavailable(f"Kafka probe failed: {type(error).__name__}."),
            "topic": topic,
            "partition_count": None,
            "message_count": None,
            "partition_end_offsets": {},
        }
    finally:
        if consumer is not None:
            consumer.close()


def correlate_kafka_delivery(kafka: dict[str, Any], collector: dict[str, Any]) -> dict[str, Any]:
    """Combine broker reachability with durable collector delivery evidence."""
    result = {
        **kafka,
        "pending_collector_events": collector.get("pending_kafka_events"),
        "failed_collector_events": collector.get("failed_kafka_events"),
        "oldest_pending_collector_event_at": collector.get("oldest_pending_kafka_at"),
    }
    failed = collector.get("failed_kafka_events")
    pending = collector.get("pending_kafka_events")
    if kafka["state"] == AVAILABLE and isinstance(failed, int) and failed > 0:
        result["state"] = STALE
        result["reason"] = (
            "The broker is reachable, but "
            f"{failed} collector events have recorded delivery failures and "
            f"{pending or 0} remain pending."
        )
    return result


def database_monitoring(
    facts: dict[str, Any],
    *,
    collector: dict[str, Any],
    now: datetime,
) -> dict[str, Any]:
    latest = facts["latest_source_observation_at"]
    state = UNAVAILABLE if latest is None else AVAILABLE
    reason = "PostgreSQL has no station observations."
    source_age_seconds = None
    if latest is not None:
        source_age_seconds = max(0, int((now - latest).total_seconds()))
        state = AVAILABLE if source_age_seconds <= 600 else STALE
        reason = (
            "PostgreSQL contains recently sourced station observations."
            if state == AVAILABLE
            else "PostgreSQL station observations are older than 10 minutes."
        )
    source_lag_seconds = None
    collector_source = collector.get("latest_source_at")
    if latest is not None and collector_source:
        collector_time = datetime.fromisoformat(str(collector_source)).astimezone(UTC)
        source_lag_seconds = max(0, int((collector_time - latest).total_seconds()))
        if source_lag_seconds > 180:
            state = STALE
            reason = "PostgreSQL persistence trails the collector by more than 180 seconds."
    return {
        "state": state,
        "reason": reason,
        "station_count": facts["station_count"],
        "station_states": facts["station_states"],
        "observation_count": facts["observation_count"],
        "streaming_receipt_count": facts["streaming_receipt_count"],
        "latest_source_observation_at": latest,
        "latest_ingested_at": facts["latest_ingested_at"],
        "latest_database_write_at": facts["latest_database_write_at"],
        "source_age_seconds": source_age_seconds,
        "collector_source_lag_seconds": source_lag_seconds,
    }


def probe_spark_state(
    path_value: str | None,
    *,
    database_facts: dict[str, Any],
    now: datetime,
) -> dict[str, Any]:
    base = Path(path_value) if path_value else None
    default = {
        "accepted_parquet_files": 0,
        "quarantine_parquet_files": 0,
        "checkpoint_file_count": 0,
        "latest_checkpoint_at": None,
        "streaming_receipt_count": database_facts["streaming_receipt_count"],
        "latest_database_write_at": database_facts["latest_database_write_at"],
    }
    if base is None:
        return {**_unavailable("Spark state path is not configured."), **default}
    try:
        files = [item for item in base.rglob("*") if item.is_file()]
    except OSError as error:
        return {
            **_unavailable(f"Spark state could not be read: {type(error).__name__}."),
            **default,
        }
    checkpoint_files = [item for item in files if "checkpoints" in item.parts]
    if not checkpoint_files:
        return {**_unavailable("No durable Spark checkpoint files are present."), **default}
    latest_timestamp = max(item.stat().st_mtime for item in checkpoint_files)
    latest = datetime.fromtimestamp(latest_timestamp, tz=UTC)
    age = max(0, int((now - latest).total_seconds()))
    state = AVAILABLE if age <= 180 else STALE
    return {
        "state": state,
        "reason": (
            "A Spark checkpoint changed within 180 seconds."
            if state == AVAILABLE
            else "Spark checkpoints exist, but none changed within 180 seconds."
        ),
        "accepted_parquet_files": sum(
            item.suffix == ".parquet" and "accepted" in item.parts for item in files
        ),
        "quarantine_parquet_files": sum(
            item.suffix == ".parquet" and "quarantine" in item.parts for item in files
        ),
        "checkpoint_file_count": len(checkpoint_files),
        "latest_checkpoint_at": latest,
        "streaming_receipt_count": database_facts["streaming_receipt_count"],
        "latest_database_write_at": database_facts["latest_database_write_at"],
    }


def model_monitoring(facts: dict[str, Any]) -> dict[str, Any]:
    latest_training_status = facts["latest_xgboost_training_status"]
    xgboost_available = facts["xgboost_model_count"] > 0
    if xgboost_available:
        state = AVAILABLE
        reason = "A registered XGBoost model version is available."
    elif latest_training_status == "insufficient_data":
        state = INSUFFICIENT_HISTORY
        reason = "The latest XGBoost run recorded insufficient genuine history."
    else:
        state = UNAVAILABLE
        reason = "No registered XGBoost model version is available."
    return {
        "state": state,
        "reason": reason,
        "registered_model_count": facts["registered_model_count"],
        "xgboost_model_count": facts["xgboost_model_count"],
        "latest_model_name": facts["latest_model_name"],
        "latest_model_version": facts["latest_model_version"],
        "latest_model_algorithm": facts["latest_model_algorithm"],
        "latest_xgboost_training_status": latest_training_status,
        "latest_xgboost_completed_at": facts["latest_xgboost_completed_at"],
        "forecast_count": facts["forecast_count"],
    }


def _unavailable(reason: str) -> dict[str, str]:
    return {"state": UNAVAILABLE, "reason": reason}


def _percentile(values: list[float], quantile: float) -> float:
    ordered = sorted(values)
    index = max(0, math.ceil(len(ordered) * quantile) - 1)
    return ordered[index]


def _rounded(value: float) -> float:
    return round(value, 3)
