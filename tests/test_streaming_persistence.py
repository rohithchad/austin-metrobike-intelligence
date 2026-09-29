"""Synthetic database checks run in a disposable schema, never production tables."""

import os
from datetime import UTC, datetime
from uuid import uuid4

import psycopg
import pytest
from psycopg import sql

from metrobike_intelligence.storage.postgres import connect, run_migrations
from metrobike_intelligence.storage.streaming import persist_events


@pytest.fixture
def database():
    url = os.getenv("POSTGRES_TEST_URL")
    if not url:
        pytest.skip("POSTGRES_TEST_URL required")
    schema = "test_persistence_" + uuid4().hex
    with connect(url) as conn:
        conn.autocommit = True
        conn.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
        conn.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(schema)))
        try:
            run_migrations(conn)
            yield conn
        finally:
            conn.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))


def event():
    return dict(
        station_id="fixture-only",
        event_id=str(uuid4()),
        source_reported_at=datetime(2026, 9, 29, tzinfo=UTC),
        source_status_updated_at=datetime(2026, 9, 29, tzinfo=UTC),
        ingested_at=datetime(2026, 9, 29, tzinfo=UTC),
        bikes_available=2,
        bikes_disabled=0,
        docks_available=8,
        docks_disabled=0,
        is_installed=True,
        is_renting=True,
        is_returning=True,
        topic="fixture",
        partition=0,
        offset=0,
        raw_json='{"fixture":true}',
        errors=[],
    )


@pytest.mark.integration
def test_replay_and_logical_identity(database):
    row = event()
    assert persist_events(database, [row]) == 1
    assert persist_events(database, [dict(row, offset=1)]) == 0
    # Even an alternative event ID cannot duplicate a station/source-time observation.
    assert persist_events(database, [dict(row, event_id=str(uuid4()), offset=2)]) == 1
    assert database.execute("SELECT count(*) FROM station_availability").fetchone()[0] == 1
    assert database.execute("SELECT name FROM stations").fetchone()[0] is None


@pytest.mark.integration
def test_failed_batch_rolls_back_then_recovers(database):
    row = event()
    bad = dict(row, station_id="bad", event_id=str(uuid4()), offset=1, bikes_available=-1)
    with pytest.raises(psycopg.errors.CheckViolation):
        persist_events(database, [row, bad])
    assert database.execute("SELECT count(*) FROM station_availability").fetchone()[0] == 0
    assert database.execute("SELECT count(*) FROM streaming_event_receipts").fetchone()[0] == 0
    assert persist_events(database, [row]) == 1
    with pytest.raises(ValueError, match="quarantined"):
        persist_events(database, [dict(row, errors=["invalid"])])


@pytest.mark.integration
def test_imported_observation_keeps_history(database):
    row = event()
    persist_events(database, [row])
    database.execute("DELETE FROM streaming_event_receipts")
    database.execute("UPDATE station_availability SET event_id = NULL")
    database.execute("UPDATE stations SET name = 'Existing metadata'")
    assert persist_events(database, [row]) == 1
    assert database.execute("SELECT count(*) FROM station_availability").fetchone()[0] == 1
    assert database.execute("SELECT name FROM stations").fetchone()[0] == "Existing metadata"


@pytest.mark.integration
def test_reused_alias_identity_rolls_back(database):
    row = event()
    persist_events(database, [row])
    alias = dict(row, event_id=str(uuid4()), offset=1)
    persist_events(database, [alias])
    with pytest.raises(ValueError, match="identity conflicts"):
        persist_events(database, [dict(alias, station_id="different", offset=2)])
    assert database.execute("SELECT count(*) FROM station_availability").fetchone()[0] == 1
