"""Safely import existing genuine SQLite collector records into PostgreSQL."""

from __future__ import annotations

import argparse
import json
import sqlite3
from pathlib import Path

import psycopg
from psycopg.types.json import Jsonb

from metrobike_intelligence.storage.postgres import connect, run_migrations


def import_sqlite(sqlite_path: Path, database_url: str | None = None) -> tuple[int, int]:
    """Copy raw snapshots and deduplicated station records without changing the SQLite source."""
    source = sqlite3.connect(sqlite_path)
    source.row_factory = sqlite3.Row
    with connect(database_url) as destination:
        run_migrations(destination)
        with destination.transaction():
            snapshot_ids = _import_snapshots(source, destination)
            _import_stations(source, destination)
            observations = _import_observations(source, destination, snapshot_ids)
    source.close()
    return len(snapshot_ids), observations


def _import_snapshots(
    source: sqlite3.Connection, destination: psycopg.Connection[tuple[object, ...]]
) -> dict[int, int]:
    snapshot_ids: dict[int, int] = {}
    for row in source.execute("SELECT * FROM raw_snapshots ORDER BY id"):
        result = destination.execute(
            """
            INSERT INTO availability_snapshots (
                source_status_updated_at, source_information_updated_at,
                source_discovery_updated_at, ingested_at, discovery_json,
                station_information_json, station_status_json
            ) VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (source_status_updated_at) DO UPDATE
                SET source_information_updated_at = EXCLUDED.source_information_updated_at
            RETURNING id
            """,
            (
                row["source_status_updated_at"],
                row["source_information_updated_at"],
                row["source_discovery_updated_at"],
                row["ingested_at"],
                Jsonb(json.loads(row["discovery_json"])),
                Jsonb(json.loads(row["station_information_json"])),
                Jsonb(json.loads(row["station_status_json"])),
            ),
        )
        snapshot_ids[int(row["id"])] = int(result.fetchone()[0])
    return snapshot_ids


def _import_stations(
    source: sqlite3.Connection, destination: psycopg.Connection[tuple[object, ...]]
) -> None:
    for row in source.execute("SELECT * FROM stations ORDER BY station_id"):
        destination.execute(
            """
            INSERT INTO stations (
                station_id, external_id, name, latitude, longitude, capacity, address,
                is_charging_station, is_virtual_station, metadata_updated_at
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (station_id) DO UPDATE SET
                external_id = EXCLUDED.external_id,
                name = EXCLUDED.name,
                latitude = EXCLUDED.latitude,
                longitude = EXCLUDED.longitude,
                capacity = EXCLUDED.capacity,
                address = EXCLUDED.address,
                is_charging_station = EXCLUDED.is_charging_station,
                is_virtual_station = EXCLUDED.is_virtual_station,
                metadata_updated_at = EXCLUDED.metadata_updated_at,
                updated_at = now()
            """,
            (
                row["station_id"],
                row["external_id"],
                row["name"],
                row["latitude"],
                row["longitude"],
                row["capacity"],
                row["address"],
                _to_boolean(row["is_charging_station"]),
                _to_boolean(row["is_virtual_station"]),
                row["updated_at"],
            ),
        )


def _import_observations(
    source: sqlite3.Connection,
    destination: psycopg.Connection[tuple[object, ...]],
    snapshot_ids: dict[int, int],
) -> int:
    inserted = 0
    for row in source.execute("SELECT * FROM station_observations ORDER BY id"):
        result = destination.execute(
            """
            INSERT INTO station_availability (
                availability_snapshot_id, station_id, source_reported_at,
                source_status_updated_at, ingested_at, bikes_available, bikes_disabled,
                docks_available, docks_disabled, is_installed, is_renting, is_returning
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (station_id, source_reported_at) DO NOTHING
            """,
            (
                snapshot_ids[int(row["raw_snapshot_id"])],
                row["station_id"],
                row["source_reported_at"],
                row["source_status_updated_at"],
                row["ingested_at"],
                row["bikes_available"],
                row["bikes_disabled"],
                row["docks_available"],
                row["docks_disabled"],
                _to_boolean(row["is_installed"]),
                _to_boolean(row["is_renting"]),
                _to_boolean(row["is_returning"]),
            ),
        )
        inserted += result.rowcount
    return inserted


def _to_boolean(value: int | None) -> bool | None:
    return None if value is None else bool(value)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("sqlite_path", type=Path)
    parser.add_argument("--database-url", help="Overrides DATABASE_URL for this command.")
    arguments = parser.parse_args()
    snapshots, observations = import_sqlite(arguments.sqlite_path, arguments.database_url)
    print(f"Imported {snapshots} raw snapshots and {observations} station observations.")


if __name__ == "__main__":
    main()
