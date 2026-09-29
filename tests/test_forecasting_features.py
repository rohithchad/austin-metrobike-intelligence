import os
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
from psycopg import sql

from metrobike_intelligence.ml.features import (
    HORIZONS,
    build_feature_dataset,
    dataset_identity,
)
from metrobike_intelligence.storage.postgres import connect, migration_files, run_migrations


def test_feature_schema_contains_all_required_horizons_and_leakage_guards() -> None:
    migration = next(path for path in migration_files() if path.name.startswith("005_")).read_text()
    for horizon in HORIZONS:
        assert f"label_bikes_{horizon}m" in migration
        assert f"label_docks_{horizon}m" in migration
        assert f"label_trainable_{horizon}m" in migration
    for field in (
        "forecast_created_at",
        "observed_capacity",
        "lag_3_bikes_available",
        "avg_bikes_180m",
        "bikes_change_per_hour",
        "prior_trip_departures_same_dow_hour",
    ):
        assert field in migration


def test_dataset_identity_is_stable_and_configuration_specific() -> None:
    as_of = datetime(2026, 9, 29, tzinfo=UTC)
    source_max = as_of - timedelta(minutes=1)
    assert dataset_identity(as_of, 600, source_max) == dataset_identity(as_of, 600, source_max)
    assert dataset_identity(as_of, 600, source_max) != dataset_identity(as_of, 300, source_max)


@pytest.fixture
def database():
    url = os.getenv("POSTGRES_TEST_URL")
    if not url:
        pytest.skip("POSTGRES_TEST_URL required")
    schema = "test_features_" + uuid4().hex
    with connect(url) as connection:
        connection.autocommit = True
        connection.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
        connection.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(schema)))
        try:
            run_migrations(connection)
            connection.autocommit = False
            yield connection
            connection.commit()
        finally:
            connection.rollback()
            connection.autocommit = True
            connection.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))


def insert_observation(
    connection, station_id, when, bikes, docks, *, renting=True, ingested_at=None
):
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
            when,
            when,
            ingested_at or when + timedelta(seconds=5),
            bikes,
            docks,
            renting,
        ),
    )


@pytest.mark.integration
def test_features_use_only_as_of_history_and_actual_irregular_future_labels(database) -> None:
    database.execute("INSERT INTO stations (station_id,name,capacity) VALUES ('s1','One',999)")
    origin = datetime(2026, 1, 5, 12, tzinfo=UTC)
    observations = (
        (0, 2, 8, True),
        (10, 4, 6, True),
        (42, 8, 4, False),  # capacity 12 and closed
        (68, 3, 7, True),
        (102, 5, 5, True),
        (130, 6, 4, True),
        (192, 7, 3, True),
    )
    for minutes, bikes, docks, renting in observations:
        insert_observation(
            database, "s1", origin + timedelta(minutes=minutes), bikes, docks, renting=renting
        )
    # This older source timestamp arrived after the +10-minute forecast was created. It
    # becomes a later feature origin but must not leak into that origin's lags or rolls.
    insert_observation(
        database,
        "s1",
        origin + timedelta(minutes=5),
        9,
        1,
        ingested_at=origin + timedelta(minutes=20),
    )

    trip_start = origin - timedelta(days=7) + timedelta(minutes=5)
    database.execute(
        """
        INSERT INTO historical_trips (
            source_trip_id,started_at,ended_at,start_station_id,end_station_id,
            duration_seconds,ingested_at,start_station_match,end_station_match
        ) VALUES
            ('available-trip',%s,%s,'s1','s1',600,%s,'name_exact','name_exact'),
            ('late-ingestion',%s,%s,'s1','s1',600,%s,'name_exact','name_exact')
        """,
        (
            trip_start,
            trip_start + timedelta(minutes=10),
            origin - timedelta(days=1),
            trip_start + timedelta(minutes=1),
            trip_start + timedelta(minutes=11),
            origin + timedelta(minutes=20),
        ),
    )
    database.commit()

    result = build_feature_dataset(database, as_of=origin + timedelta(minutes=195))
    assert result.feature_rows == 8
    row = database.execute(
        """
        SELECT observed_capacity,forecast_created_at,lag_1_bikes_available,
               avg_bikes_30m,bikes_change_per_hour,
               prior_trip_departures_same_dow_hour,prior_trip_arrivals_same_dow_hour,
               label_bikes_30m,label_observed_at_30m,label_timing_error_seconds_30m,
               label_capacity_changed_30m,label_had_closure_30m,label_trainable_30m,
               label_bikes_60m,label_trainable_60m
        FROM station_forecast_features
        WHERE dataset_id=%s AND feature_at=%s
        """,
        (result.dataset_id, origin + timedelta(minutes=10)),
    ).fetchone()
    assert row[0:5] == (10, origin + timedelta(minutes=10, seconds=5), 2, 3.0, 12.0)
    assert row[5:7] == (1, 1)
    assert row[7:10] == (8, origin + timedelta(minutes=42), 120)
    assert row[10:13] == (True, True, False)
    assert row[13:15] == (3, False)

    # Rebuilding the same cutoff replaces the deterministic dataset instead of duplicating it.
    replay = build_feature_dataset(database, as_of=origin + timedelta(minutes=195))
    assert replay.dataset_id == result.dataset_id
    assert (
        database.execute(
            "SELECT count(*) FROM station_forecast_features WHERE dataset_id=%s",
            (result.dataset_id,),
        ).fetchone()[0]
        == 8
    )

    # A prior cutoff cannot see later observations as features or labels.
    early = build_feature_dataset(database, as_of=origin + timedelta(minutes=45))
    assert early.feature_rows == 4
    early_row = database.execute(
        """
        SELECT label_bikes_30m,label_bikes_60m
        FROM station_forecast_features WHERE dataset_id=%s AND feature_at=%s
        """,
        (early.dataset_id, origin + timedelta(minutes=10)),
    ).fetchone()
    assert early_row == (8, None)

    # The +5-minute row has an eligible source time but was not ingested by this cutoff.
    before_late_arrival = build_feature_dataset(database, as_of=origin + timedelta(minutes=15))
    assert before_late_arrival.feature_rows == 2


@pytest.mark.integration
def test_unavailable_future_labels_remain_null_and_untrainable(database) -> None:
    database.execute("INSERT INTO stations (station_id,name) VALUES ('s1','One')")
    observed = datetime(2026, 1, 5, 12, tzinfo=UTC)
    insert_observation(database, "s1", observed, 2, 8)
    database.commit()
    result = build_feature_dataset(database, as_of=observed + timedelta(hours=4))
    row = database.execute(
        """
        SELECT label_bikes_30m,label_trainable_30m,label_bikes_180m,label_trainable_180m
        FROM station_forecast_features WHERE dataset_id=%s
        """,
        (result.dataset_id,),
    ).fetchone()
    assert row == (None, False, None, False)
    assert result.label_coverage["30"] == {"available": 0, "trainable": 0}
