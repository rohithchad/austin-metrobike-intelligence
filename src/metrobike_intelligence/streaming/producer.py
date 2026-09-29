"""Reliable Kafka delivery for durable station-observation outbox events."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any

from confluent_kafka import KafkaError, Message, Producer

from metrobike_intelligence.collector.storage import KafkaOutboxEvent, SQLiteObservationStore

LOGGER = logging.getLogger(__name__)


class KafkaPublishError(RuntimeError):
    """The outbox could not be submitted to Kafka."""


@dataclass(frozen=True)
class PublishResult:
    delivered: int
    failed: int
    pending: int


class KafkaObservationPublisher:
    """Publish pending SQLite outbox events with delivery acknowledgement handling."""

    def __init__(
        self,
        store: SQLiteObservationStore,
        bootstrap_servers: str,
        *,
        producer: Any | None = None,
        delivery_timeout_seconds: float = 15.0,
    ) -> None:
        self.store = store
        self.delivery_timeout_seconds = delivery_timeout_seconds
        self._producer = producer or Producer(
            {
                "bootstrap.servers": bootstrap_servers,
                "client.id": "austin-metrobike-collector",
                "acks": "all",
                "enable.idempotence": True,
                "retries": 10,
                "delivery.timeout.ms": int(delivery_timeout_seconds * 1000),
            }
        )

    def publish_pending(self, limit: int = 500) -> PublishResult:
        events = self.store.pending_kafka_events(limit)
        outcomes: dict[str, str | None] = {}
        for event in events:
            try:
                self._produce(event, outcomes)
            except Exception as error:
                outcomes[event.event_id] = str(error)
        remaining = self._producer.flush(self.delivery_timeout_seconds)
        if remaining:
            for event in events:
                outcomes.setdefault(event.event_id, "Kafka delivery timed out")

        delivered = 0
        failed = 0
        for event in events:
            error = outcomes.get(event.event_id, "Kafka delivery callback was not received")
            if error is None:
                self.store.mark_kafka_published(event.event_id)
                delivered += 1
            else:
                self.store.mark_kafka_failed(event.event_id, error)
                failed += 1
        result = PublishResult(delivered, failed, self.store.pending_kafka_event_count())
        LOGGER.info(
            "kafka_outbox_delivery",
            extra={
                "delivered": result.delivered,
                "failed": result.failed,
                "pending": result.pending,
            },
        )
        return result

    def close(self) -> None:
        self._producer.flush(self.delivery_timeout_seconds)

    def _produce(self, event: KafkaOutboxEvent, outcomes: dict[str, str | None]) -> None:
        def delivered(error: KafkaError | None, _: Message | None) -> None:
            outcomes[event.event_id] = str(error) if error else None

        for attempt in range(3):
            try:
                self._producer.produce(
                    event.topic,
                    key=event.message_key.encode(),
                    value=event.payload_json.encode(),
                    on_delivery=delivered,
                )
                self._producer.poll(0)
                return
            except BufferError:
                self._producer.poll(1)
        raise KafkaPublishError(f"Producer queue remained full for event {event.event_id}")
