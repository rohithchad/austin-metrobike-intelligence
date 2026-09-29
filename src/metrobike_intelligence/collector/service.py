"""Long-running, standalone collector for genuine Austin MetroBike availability data."""

from __future__ import annotations

import argparse
import logging
import os
import signal
from pathlib import Path
from threading import Event

from metrobike_intelligence.collector.gbfs import AustinGBFSClient, GBFSError
from metrobike_intelligence.collector.storage import SQLiteObservationStore
from metrobike_intelligence.collector.validation import StationObservationValidator
from metrobike_intelligence.logging import configure_logging
from metrobike_intelligence.streaming.producer import KafkaObservationPublisher, KafkaPublishError

LOGGER = logging.getLogger(__name__)
FAILURE_RETRY_SECONDS = 30


class StationAvailabilityCollector:
    """Fetch, persist, and schedule genuine GBFS station availability snapshots."""

    def __init__(
        self,
        client: AustinGBFSClient,
        store: SQLiteObservationStore,
        validator: StationObservationValidator | None = None,
        publisher: KafkaObservationPublisher | None = None,
    ) -> None:
        self.client = client
        self.store = store
        self.validator = validator or StationObservationValidator()
        self.publisher = publisher

    def collect_once(self) -> int:
        snapshot = self.client.fetch_snapshot()
        validated = self.validator.validate(snapshot)
        result = self.store.persist(snapshot, validated)
        LOGGER.info(
            "snapshot_persisted",
            extra={
                "source_status_updated_at": snapshot.status.last_updated.isoformat(),
                "raw_snapshots_inserted": result.raw_snapshots_inserted,
                "observations_inserted": result.observations_inserted,
                "events_enqueued": result.events_enqueued,
                "rejected_records": result.rejected_records,
                "quality_counts": result.quality_counts,
                "observation_count": self.store.observation_count(),
                "poll_after_seconds": snapshot.poll_after_seconds,
            },
        )
        if self.publisher:
            try:
                self.publisher.publish_pending()
            except KafkaPublishError:
                LOGGER.exception(
                    "kafka_publish_deferred",
                    extra={"pending": self.store.pending_kafka_event_count()},
                )
        return snapshot.poll_after_seconds

    def run_forever(self, stop_event: Event, max_cycles: int | None = None) -> None:
        cycles = 0
        while not stop_event.is_set() and (max_cycles is None or cycles < max_cycles):
            try:
                wait_seconds = self.collect_once()
                cycles += 1
            except GBFSError:
                LOGGER.exception(
                    "snapshot_collection_failed",
                    extra={"retry_in_seconds": FAILURE_RETRY_SECONDS},
                )
                wait_seconds = FAILURE_RETRY_SECONDS
            if not stop_event.is_set() and (max_cycles is None or cycles < max_cycles):
                LOGGER.info("collector_waiting", extra={"wait_seconds": wait_seconds})
                stop_event.wait(wait_seconds)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", type=Path, default=Path("data/observations.sqlite3"))
    parser.add_argument("--once", action="store_true", help="Collect one snapshot and exit.")
    parser.add_argument("--max-cycles", type=int, help="Collect this many snapshots, then exit.")
    parser.add_argument(
        "--kafka-bootstrap-servers",
        default=os.getenv("KAFKA_BOOTSTRAP_SERVERS"),
        help="Enable durable outbox delivery to Kafka at these bootstrap servers.",
    )
    arguments = parser.parse_args()
    if arguments.max_cycles is not None and arguments.max_cycles < 1:
        parser.error("--max-cycles must be at least 1")

    configure_logging()
    stop_event = Event()

    def request_shutdown(_: int, __: object) -> None:
        LOGGER.info("collector_shutdown_requested")
        stop_event.set()

    signal.signal(signal.SIGINT, request_shutdown)
    signal.signal(signal.SIGTERM, request_shutdown)
    with AustinGBFSClient() as client, SQLiteObservationStore(arguments.database) as store:
        publisher = (
            KafkaObservationPublisher(store, arguments.kafka_bootstrap_servers)
            if arguments.kafka_bootstrap_servers
            else None
        )
        try:
            collector = StationAvailabilityCollector(client, store, publisher=publisher)
            if arguments.once:
                collector.collect_once()
            else:
                collector.run_forever(stop_event, max_cycles=arguments.max_cycles)
        finally:
            if publisher:
                publisher.close()


if __name__ == "__main__":
    main()
