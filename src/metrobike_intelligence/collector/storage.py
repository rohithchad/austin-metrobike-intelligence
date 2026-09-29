"""Durable local storage for genuine GBFS collection records."""

from __future__ import annotations

import json
import sqlite3
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from metrobike_intelligence.collector.gbfs import StationMetadata, StationSnapshot, StationStatus
from metrobike_intelligence.collector.validation import RejectedRecord, ValidatedSnapshot
from metrobike_intelligence.streaming.events import (
    STATION_OBSERVATION_TOPIC,
    build_station_observation_event,
)


@dataclass(frozen=True)
class PersistResult:
    raw_snapshots_inserted: int
    observations_inserted: int
    rejected_records: int
    quality_counts: dict[str, int]
    events_enqueued: int


@dataclass(frozen=True)
class KafkaOutboxEvent:
    event_id: str
    topic: str
    message_key: str
    payload_json: str
    attempt_count: int
    last_error: str | None


class SQLiteObservationStore:
    """Store raw source documents and normalized station observations in SQLite."""

    def __init__(self, database_path: str | Path) -> None:
        self.path = Path(database_path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._connection = sqlite3.connect(self.path)
        self._connection.execute("PRAGMA foreign_keys = ON")
        self._connection.execute("PRAGMA journal_mode = WAL")
        self._initialize()

    def close(self) -> None:
        self._connection.close()

    def __enter__(self) -> SQLiteObservationStore:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def _initialize(self) -> None:
        self._connection.executescript(
            """
            CREATE TABLE IF NOT EXISTS raw_snapshots (
                id INTEGER PRIMARY KEY,
                source_status_updated_at TEXT NOT NULL UNIQUE,
                source_information_updated_at TEXT NOT NULL,
                source_discovery_updated_at TEXT NOT NULL,
                ingested_at TEXT NOT NULL,
                discovery_json TEXT NOT NULL,
                station_information_json TEXT NOT NULL,
                station_status_json TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS stations (
                station_id TEXT PRIMARY KEY,
                external_id TEXT,
                name TEXT NOT NULL,
                latitude REAL NOT NULL,
                longitude REAL NOT NULL,
                capacity INTEGER,
                address TEXT,
                is_charging_station INTEGER,
                is_virtual_station INTEGER,
                updated_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS station_observations (
                id INTEGER PRIMARY KEY,
                raw_snapshot_id INTEGER NOT NULL REFERENCES raw_snapshots(id),
                station_id TEXT NOT NULL REFERENCES stations(station_id),
                source_reported_at TEXT NOT NULL,
                source_status_updated_at TEXT NOT NULL,
                ingested_at TEXT NOT NULL,
                bikes_available INTEGER NOT NULL,
                bikes_disabled INTEGER NOT NULL,
                docks_available INTEGER NOT NULL,
                docks_disabled INTEGER NOT NULL,
                is_installed INTEGER NOT NULL,
                is_renting INTEGER NOT NULL,
                is_returning INTEGER NOT NULL,
                UNIQUE(station_id, source_reported_at)
            );

            CREATE INDEX IF NOT EXISTS ix_station_observations_station_time
                ON station_observations(station_id, source_reported_at);

            CREATE TABLE IF NOT EXISTS quarantined_records (
                id INTEGER PRIMARY KEY,
                raw_snapshot_id INTEGER NOT NULL REFERENCES raw_snapshots(id),
                record_type TEXT NOT NULL,
                station_id TEXT,
                source_reported_at TEXT,
                error_codes_json TEXT NOT NULL,
                error_details_json TEXT NOT NULL,
                quarantined_at TEXT NOT NULL,
                UNIQUE(
                    raw_snapshot_id, record_type, station_id, source_reported_at, error_codes_json
                )
            );

            CREATE TABLE IF NOT EXISTS snapshot_quality_metrics (
                raw_snapshot_id INTEGER NOT NULL REFERENCES raw_snapshots(id),
                metric_name TEXT NOT NULL,
                metric_count INTEGER NOT NULL,
                recorded_at TEXT NOT NULL,
                PRIMARY KEY (raw_snapshot_id, metric_name)
            );

            CREATE TABLE IF NOT EXISTS kafka_outbox (
                event_id TEXT PRIMARY KEY,
                topic TEXT NOT NULL,
                message_key TEXT NOT NULL,
                payload_json TEXT NOT NULL,
                created_at TEXT NOT NULL,
                published_at TEXT,
                attempt_count INTEGER NOT NULL DEFAULT 0,
                last_error TEXT
            );

            CREATE INDEX IF NOT EXISTS ix_kafka_outbox_pending
                ON kafka_outbox(created_at) WHERE published_at IS NULL;
            """
        )
        self._connection.commit()

    def persist(
        self,
        snapshot: StationSnapshot,
        validated: ValidatedSnapshot,
        ingested_at: datetime | None = None,
    ) -> PersistResult:
        """Persist source data, accepted records, quality counts, and quarantined records."""
        ingested = (ingested_at or datetime.now(UTC)).astimezone(UTC).isoformat()
        raw_cursor = self._connection.execute(
            """
            INSERT OR IGNORE INTO raw_snapshots (
                source_status_updated_at, source_information_updated_at,
                source_discovery_updated_at, ingested_at, discovery_json,
                station_information_json, station_status_json
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                snapshot.status.last_updated.isoformat(),
                snapshot.information.last_updated.isoformat(),
                snapshot.discovery.last_updated.isoformat(),
                ingested,
                json.dumps(snapshot.raw_discovery, sort_keys=True),
                json.dumps(snapshot.raw_information, sort_keys=True),
                json.dumps(snapshot.raw_status, sort_keys=True),
            ),
        )
        raw_inserted = raw_cursor.rowcount
        raw_id = self._raw_snapshot_id(snapshot.status.last_updated.isoformat())
        for metadata in validated.accepted_metadata:
            self._upsert_station(metadata, ingested)
        observations_inserted = 0
        events_enqueued = 0
        rejected = list(validated.rejected_records)
        for status in validated.accepted_statuses:
            cursor = self._connection.execute(
                """
                INSERT OR IGNORE INTO station_observations (
                    raw_snapshot_id, station_id, source_reported_at, source_status_updated_at,
                    ingested_at, bikes_available, bikes_disabled, docks_available, docks_disabled,
                    is_installed, is_renting, is_returning
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    raw_id,
                    status.station_id,
                    status.last_reported.isoformat(),
                    snapshot.status.last_updated.isoformat(),
                    ingested,
                    status.vehicles_available,
                    status.vehicles_disabled,
                    status.docks_available,
                    status.docks_disabled,
                    int(status.is_installed),
                    int(status.is_renting),
                    int(status.is_returning),
                ),
            )
            observations_inserted += cursor.rowcount
            if cursor.rowcount == 1:
                events_enqueued += self._enqueue_observation_event(
                    status,
                    snapshot.status.last_updated,
                    datetime.fromisoformat(ingested),
                )
            else:
                rejected.append(
                    RejectedRecord(
                        "station_availability",
                        status.station_id,
                        status.last_reported,
                        (),
                    )
                )
        quality_counts = dict(validated.quality_counts)
        duplicate_count = sum(not record.issues for record in rejected)
        if duplicate_count:
            quality_counts["rejected_duplicate_observation"] = (
                quality_counts.get("rejected_duplicate_observation", 0) + duplicate_count
            )
        quality_counts["rejected_records"] = len(rejected)
        for rejected_record in rejected:
            self._quarantine(raw_id, rejected_record, ingested)
        self._record_quality_counts(raw_id, quality_counts, ingested)
        self._connection.commit()
        return PersistResult(
            raw_inserted,
            observations_inserted,
            len(rejected),
            quality_counts,
            events_enqueued,
        )

    def observation_count(self) -> int:
        row = self._connection.execute("SELECT COUNT(*) FROM station_observations").fetchone()
        return int(row[0])

    def raw_snapshot_count(self) -> int:
        return int(self._connection.execute("SELECT COUNT(*) FROM raw_snapshots").fetchone()[0])

    def quality_counts(self) -> dict[str, int]:
        """Return aggregated monitoring counters from durable snapshot quality records."""
        rows = self._connection.execute(
            "SELECT metric_name, SUM(metric_count) "
            "FROM snapshot_quality_metrics GROUP BY metric_name"
        ).fetchall()
        return {str(name): int(count) for name, count in rows}

    def pending_kafka_events(self, limit: int = 500) -> tuple[KafkaOutboxEvent, ...]:
        rows = self._connection.execute(
            """
            SELECT event_id, topic, message_key, payload_json, attempt_count, last_error
            FROM kafka_outbox
            WHERE published_at IS NULL
            ORDER BY created_at, event_id
            LIMIT ?
            """,
            (limit,),
        ).fetchall()
        return tuple(KafkaOutboxEvent(*row) for row in rows)

    def pending_kafka_event_count(self) -> int:
        row = self._connection.execute(
            "SELECT COUNT(*) FROM kafka_outbox WHERE published_at IS NULL"
        ).fetchone()
        return int(row[0])

    def mark_kafka_published(self, event_id: str, published_at: datetime | None = None) -> None:
        timestamp = (published_at or datetime.now(UTC)).astimezone(UTC).isoformat()
        self._connection.execute(
            """
            UPDATE kafka_outbox
            SET published_at = ?, attempt_count = attempt_count + 1, last_error = NULL
            WHERE event_id = ?
            """,
            (timestamp, event_id),
        )
        self._connection.commit()

    def mark_kafka_failed(self, event_id: str, error: str) -> None:
        self._connection.execute(
            """
            UPDATE kafka_outbox
            SET attempt_count = attempt_count + 1, last_error = ?
            WHERE event_id = ?
            """,
            (error, event_id),
        )
        self._connection.commit()

    def _raw_snapshot_id(self, source_status_updated_at: str) -> int:
        row = self._connection.execute(
            "SELECT id FROM raw_snapshots WHERE source_status_updated_at = ?",
            (source_status_updated_at,),
        ).fetchone()
        if row is None:
            raise RuntimeError("Raw snapshot insertion did not produce a durable record")
        return int(row[0])

    def _upsert_station(self, station: StationMetadata, updated_at: str) -> None:
        self._connection.execute(
            """
            INSERT INTO stations (
                station_id, external_id, name, latitude, longitude, capacity, address,
                is_charging_station, is_virtual_station, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(station_id) DO UPDATE SET
                external_id = excluded.external_id,
                name = excluded.name,
                latitude = excluded.latitude,
                longitude = excluded.longitude,
                capacity = excluded.capacity,
                address = excluded.address,
                is_charging_station = excluded.is_charging_station,
                is_virtual_station = excluded.is_virtual_station,
                updated_at = excluded.updated_at
            """,
            (
                station.station_id,
                station.external_id,
                station.display_name,
                station.latitude,
                station.longitude,
                station.capacity,
                station.address,
                _sqlite_boolean(station.is_charging_station),
                _sqlite_boolean(station.is_virtual_station),
                updated_at,
            ),
        )

    def _quarantine(
        self, raw_snapshot_id: int, record: RejectedRecord, quarantined_at: str
    ) -> None:
        codes = [issue.code for issue in record.issues] or ["duplicate_observation"]
        details = [issue.detail for issue in record.issues] or [
            "Already stored station/time event."
        ]
        self._connection.execute(
            """
            INSERT OR IGNORE INTO quarantined_records (
                raw_snapshot_id, record_type, station_id, source_reported_at,
                error_codes_json, error_details_json, quarantined_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                raw_snapshot_id,
                record.record_type,
                record.station_id,
                record.source_reported_at.isoformat() if record.source_reported_at else None,
                json.dumps(codes),
                json.dumps(details),
                quarantined_at,
            ),
        )

    def _record_quality_counts(
        self, raw_snapshot_id: int, counts: dict[str, int], recorded_at: str
    ) -> None:
        for metric_name, metric_count in counts.items():
            self._connection.execute(
                """
                INSERT INTO snapshot_quality_metrics (
                    raw_snapshot_id, metric_name, metric_count, recorded_at
                ) VALUES (?, ?, ?, ?)
                ON CONFLICT(raw_snapshot_id, metric_name) DO UPDATE
                    SET metric_count = excluded.metric_count
                """,
                (raw_snapshot_id, metric_name, metric_count, recorded_at),
            )

    def _enqueue_observation_event(
        self,
        status: StationStatus,
        source_status_updated_at: datetime,
        ingested_at: datetime,
    ) -> int:
        event = build_station_observation_event(status, source_status_updated_at, ingested_at)
        cursor = self._connection.execute(
            """
            INSERT OR IGNORE INTO kafka_outbox (
                event_id, topic, message_key, payload_json, created_at
            ) VALUES (?, ?, ?, ?, ?)
            """,
            (
                event["event_id"],
                STATION_OBSERVATION_TOPIC,
                event["station_id"],
                json.dumps(event, sort_keys=True, separators=(",", ":")),
                ingested_at.isoformat(),
            ),
        )
        return cursor.rowcount


def _sqlite_boolean(value: bool | None) -> int | None:
    return None if value is None else int(value)
