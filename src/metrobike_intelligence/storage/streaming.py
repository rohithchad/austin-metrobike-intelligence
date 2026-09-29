"""Transactional, replay-safe serving-store writes from committed Parquet events."""

import json
from datetime import timezone

from psycopg.types.json import Jsonb

FIELDS = (
    "station_id",
    "source_reported_at",
    "source_status_updated_at",
    "ingested_at",
    "bikes_available",
    "bikes_disabled",
    "docks_available",
    "docks_disabled",
    "is_installed",
    "is_renting",
    "is_returning",
    "event_id",
)


def persist_events(connection, events):
    """Commit the whole batch or none; first observation wins on station/source time.

    A receipt is committed atomically with its observation. Errors propagate so Spark
    cannot checkpoint a failed batch. Repeated calls after an ambiguous commit are safe.
    """
    count = 0
    with connection.transaction():
        connection.execute("SET LOCAL TIME ZONE 'UTC'")
        connection.execute("SET LOCAL statement_timeout = '30s'")
        for event in events:
            if event.get("errors"):
                raise ValueError("Refusing to persist quarantined event")
            connection.execute(
                "INSERT INTO stations (station_id) VALUES (%s) ON CONFLICT DO NOTHING",
                (event["station_id"],),
            )
            values = [event[field] for field in FIELDS]
            # PySpark returns naive UTC datetime objects in the UTC Docker runtime.
            for index in (1, 2, 3):
                if values[index].tzinfo is None:
                    values[index] = values[index].replace(tzinfo=timezone.utc)  # noqa: UP017
            observation = connection.execute(
                """
                INSERT INTO station_availability (
                    station_id, source_reported_at, source_status_updated_at, ingested_at,
                    bikes_available, bikes_disabled, docks_available, docks_disabled,
                    is_installed, is_renting, is_returning, event_id
                ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                ON CONFLICT (station_id, source_reported_at) DO UPDATE
                    SET event_id = COALESCE(station_availability.event_id, EXCLUDED.event_id)
                RETURNING id
                """,
                values,
            ).fetchone()[0]
            receipt = connection.execute(
                """
                INSERT INTO streaming_event_receipts (
                    event_id, observation_id, kafka_topic, kafka_partition, kafka_offset, raw_event
                ) VALUES (%s,%s,%s,%s,%s,%s)
                ON CONFLICT (event_id) DO NOTHING
                RETURNING event_id
                """,
                (
                    event["event_id"],
                    observation,
                    event["topic"],
                    event["partition"],
                    event["offset"],
                    Jsonb(json.loads(event["raw_json"])),
                ),
            ).fetchone()
            if receipt is None:
                existing = connection.execute(
                    "SELECT observation_id FROM streaming_event_receipts WHERE event_id = %s",
                    (event["event_id"],),
                ).fetchone()
                if existing is None or existing[0] != observation:
                    raise ValueError("Event identity conflicts with an existing receipt")
            count += receipt is not None
    return count
