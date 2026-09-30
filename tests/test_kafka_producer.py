import json
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import UUID

from metrobike_intelligence.collector.service import StationAvailabilityCollector
from metrobike_intelligence.collector.storage import SQLiteObservationStore
from metrobike_intelligence.collector.validation import StationObservationValidator
from metrobike_intelligence.streaming.producer import KafkaObservationPublisher, KafkaPublishError
from tests.test_collector_storage import _snapshot


class SuccessfulProducer:
    def __init__(self) -> None:
        self.messages: list[dict[str, object]] = []

    def produce(self, topic, *, key, value, on_delivery) -> None:
        self.messages.append({"topic": topic, "key": key, "value": value})
        on_delivery(None, None)

    def poll(self, _: float) -> None:
        return None

    def flush(self, _: float) -> int:
        return 0


class FailingProducer(SuccessfulProducer):
    def produce(self, topic, *, key, value, on_delivery) -> None:
        self.messages.append({"topic": topic, "key": key, "value": value})
        on_delivery(RuntimeError("broker unavailable"), None)


class TimeoutProducer(SuccessfulProducer):
    def produce(self, topic, *, key, value, on_delivery) -> None:
        self.messages.append({"topic": topic, "key": key, "value": value})

    def flush(self, _: float) -> int:
        return len(self.messages)

    def purge(self, **_: object) -> None:
        return None


def _store_with_event(path: Path) -> SQLiteObservationStore:
    snapshot = _snapshot()
    store = SQLiteObservationStore(path)
    validated = StationObservationValidator().validate(
        snapshot, datetime(2026, 9, 29, 8, 28, 30, tzinfo=UTC)
    )
    store.persist(snapshot, validated, datetime(2026, 9, 29, 8, 28, 30, tzinfo=UTC))
    return store


def test_publishes_versioned_event_with_station_key_and_stable_id(tmp_path: Path) -> None:
    with _store_with_event(tmp_path / "observations.sqlite3") as store:
        producer = SuccessfulProducer()
        publisher = KafkaObservationPublisher(store, "unused:9092", producer=producer)
        result = publisher.publish_pending()

        assert result.delivered == 1
        assert result.failed == 0
        assert result.pending == 0
        message = producer.messages[0]
        payload = json.loads(message["value"])
        assert message["topic"] == "metrobike.station-observations"
        assert message["key"] == b"1"
        assert payload["schema_version"] == "1.0"
        assert payload["station_id"] == "1"
        assert payload["source_reported_at"] == "2026-09-29T08:27:11.535000+00:00"
        assert payload["ingested_at"] == "2026-09-29T08:28:30+00:00"
        UUID(payload["event_id"])


def test_delivery_failure_keeps_event_pending_for_retry(tmp_path: Path) -> None:
    with _store_with_event(tmp_path / "observations.sqlite3") as store:
        result = KafkaObservationPublisher(
            store, "unused:9092", producer=FailingProducer()
        ).publish_pending()

        assert result.delivered == 0
        assert result.failed == 1
        assert result.pending == 1
        pending = store.pending_kafka_events()[0]
        assert pending.attempt_count == 1
        assert pending.last_error == "broker unavailable"


def test_collector_keeps_durable_observation_when_publisher_is_unavailable(tmp_path: Path) -> None:
    snapshot = _snapshot()
    now = datetime.now(UTC)
    status = replace(snapshot.statuses[0], last_reported=now - timedelta(seconds=1))
    snapshot = replace(
        snapshot,
        status=replace(snapshot.status, last_updated=now),
        statuses=(status,),
    )

    class StaticClient:
        def fetch_snapshot(self):
            return snapshot

    class UnavailablePublisher:
        def publish_pending(self):
            raise KafkaPublishError("broker unavailable")

    with SQLiteObservationStore(tmp_path / "observations.sqlite3") as store:
        collector = StationAvailabilityCollector(
            StaticClient(), store, publisher=UnavailablePublisher()
        )

        assert collector.collect_once() == 30
        assert store.observation_count() == 1
        assert store.pending_kafka_event_count() == 1


def test_delivery_timeout_recreates_managed_producer_for_next_retry(tmp_path: Path) -> None:
    producers = [TimeoutProducer(), SuccessfulProducer()]
    configurations = []

    def factory(configuration):
        configurations.append(configuration)
        return producers[len(configurations) - 1]

    with _store_with_event(tmp_path / "observations.sqlite3") as store:
        publisher = KafkaObservationPublisher(
            store,
            "kafka:29092",
            producer_factory=factory,
            delivery_timeout_seconds=1,
        )

        failed = publisher.publish_pending()
        recovered = publisher.publish_pending()

        assert failed.failed == 1
        assert failed.pending == 1
        assert recovered.delivered == 1
        assert recovered.pending == 0
        assert len(configurations) == 2
        assert configurations[1]["bootstrap.servers"] == "kafka:29092"
