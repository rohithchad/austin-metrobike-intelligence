import os
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
from psycopg import sql

from metrobike_intelligence.storage.postgres import connect, migration_files, run_migrations


def test_analytics_migration_labels_observations_and_trip_statistics() -> None:
    migration = next(path for path in migration_files() if path.name.startswith("004_")).read_text()
    for view in (
        "analytics_current_station_availability",
        "analytics_station_inventory_history",
        "analytics_station_hourly_patterns",
        "analytics_station_constraint_patterns",
        "analytics_station_status_changes",
        "analytics_trip_kiosk_hourly_trends",
        "analytics_station_utilization_indicators",
    ):
        assert f"CREATE VIEW {view}" in migration
    assert "observed_inventory" in migration
    assert "derived_trip_activity" in migration
    assert "unobserved_or_unchanged" in migration


@pytest.fixture
def database():
    url = os.getenv("POSTGRES_TEST_URL")
    if not url:
        pytest.skip("POSTGRES_TEST_URL required")
    schema = "test_analytics_" + uuid4().hex
    with connect(url) as connection:
        connection.autocommit = True
        connection.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
        connection.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(schema)))
        try:
            run_migrations(connection)
            yield connection
        finally:
            connection.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))


def insert_observation(connection, station_id, observed_at, bikes, docks, renting=True):
    connection.execute(
        """
        INSERT INTO station_availability (
            station_id,source_reported_at,source_status_updated_at,ingested_at,
            bikes_available,bikes_disabled,docks_available,docks_disabled,
            is_installed,is_renting,is_returning
        ) VALUES (%s,%s,%s,%s,%s,0,%s,0,true,%s,true)
        """,
        (
            station_id,
            observed_at,
            observed_at,
            observed_at + timedelta(seconds=5),
            bikes,
            docks,
            renting,
        ),
    )


@pytest.mark.integration
def test_inventory_views_expose_gaps_constraints_freshness_and_status(database) -> None:
    database.execute(
        "INSERT INTO stations (station_id,name,capacity) VALUES "
        "('s1','Station One',10),('s2','Station Two',10)"
    )
    first = datetime(2026, 9, 29, 8, tzinfo=UTC)
    insert_observation(database, "s1", first, 0, 10)
    insert_observation(database, "s1", first + timedelta(hours=1), 10, 0, renting=False)
    insert_observation(database, "s2", first, 5, 5)

    current = database.execute(
        "SELECT station_id,inventory_state,measure_type,freshness_status "
        "FROM analytics_current_station_availability ORDER BY station_id"
    ).fetchall()
    assert current == [
        ("s1", "full", "observed_inventory", "stale"),
        ("s2", "available", "observed_inventory", "stale"),
    ]
    history = database.execute(
        "SELECT inventory_state,seconds_until_next_observation,interval_coverage "
        "FROM analytics_station_inventory_history WHERE station_id='s1' ORDER BY observed_at"
    ).fetchall()
    assert history[0] == ("empty", 3600, "unobserved_or_unchanged")
    assert history[1] == ("full", None, "latest_observation")
    assert (
        database.execute("SELECT count(*) FROM analytics_station_status_changes").fetchone()[0] == 1
    )
    constraints = database.execute(
        "SELECT constraint_type,sum(constrained_observation_count) "
        "FROM analytics_station_constraint_patterns GROUP BY 1 ORDER BY 1"
    ).fetchall()
    assert constraints == [("empty", 1), ("full", 1)]


@pytest.mark.integration
def test_trip_views_are_derived_and_do_not_create_inventory(database) -> None:
    database.execute("INSERT INTO stations (station_id,name) VALUES ('s1','Station One')")
    started = datetime(2013, 12, 12, 18, tzinfo=UTC)
    database.execute(
        """
        INSERT INTO historical_trips (
            source_trip_id,started_at,ended_at,start_station_id,end_station_id,
            duration_seconds,checkout_kiosk_id,checkout_kiosk_name,
            return_kiosk_id,return_kiosk_name,start_station_match,end_station_match
        ) VALUES ('trip-1',%s,%s,'s1','s1',600,'old-1','Station One',
                  'old-1','Station One','name_exact','name_exact')
        """,
        (started, started + timedelta(minutes=10)),
    )
    indicator = database.execute(
        "SELECT measure_type,matched_checkout_count,matched_return_count,matched_net_bike_flow "
        "FROM analytics_station_utilization_indicators"
    ).fetchone()
    assert indicator == ("derived_trip_activity", 1, 1, 0)
    trends = database.execute(
        "SELECT sum(checkout_count),sum(return_count),min(measure_type) "
        "FROM analytics_trip_kiosk_hourly_trends"
    ).fetchone()
    assert trends == (1, 1, "derived_trip_activity")
    assert database.execute("SELECT count(*) FROM station_availability").fetchone()[0] == 0
