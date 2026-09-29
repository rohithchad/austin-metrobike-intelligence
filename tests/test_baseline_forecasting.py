import os
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
from psycopg import sql

from metrobike_intelligence.ml.baselines import (
    ForecastExample,
    calculate_metrics,
    chronological_split,
    evaluate_baselines,
    publish_persistence_forecasts,
)
from metrobike_intelligence.ml.features import HORIZONS, build_feature_dataset
from metrobike_intelligence.storage.postgres import connect, run_migrations


def example(number: int) -> ForecastExample:
    feature_at = datetime(2026, 1, 1, tzinfo=UTC) + timedelta(hours=number)
    return ForecastExample(
        station_id=f"s{number % 2}",
        feature_at=feature_at,
        label_at=feature_at + timedelta(minutes=30),
        austin_hour=feature_at.hour,
        current_bikes=float(number),
        current_docks=float(20 - number),
        rolling_bikes=float(number),
        rolling_docks=float(20 - number),
        rolling_observations=2,
        label_bikes=float(number + 1),
        label_docks=float(19 - number),
    )


def test_chronological_split_never_shuffles_future_origins_backward() -> None:
    rows = [example(number) for number in reversed(range(10))]
    split = chronological_split(rows)
    assert [row.current_bikes for row in split.train] == list(map(float, range(6)))
    assert [row.current_bikes for row in split.validation] == [6.0, 7.0]
    assert [row.current_bikes for row in split.test] == [8.0, 9.0]
    assert split.train[-1].feature_at < split.validation[0].feature_at
    assert split.validation[-1].feature_at < split.test[0].feature_at


def test_metrics_report_bikes_and_docks_separately() -> None:
    rows = [example(0), example(1)]
    metrics = calculate_metrics(
        [(rows[0], 2.0, 20.0), (rows[1], 1.0, 16.0)]
    )
    assert metrics.bikes_mae == 1.0
    assert metrics.bikes_rmse == 1.0
    assert metrics.docks_mae == 1.5
    assert metrics.docks_rmse == pytest.approx((2.5) ** 0.5)


@pytest.fixture
def database():
    url = os.getenv("POSTGRES_TEST_URL")
    if not url:
        pytest.skip("POSTGRES_TEST_URL required")
    schema = "test_baselines_" + uuid4().hex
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


@pytest.mark.integration
def test_all_baselines_evaluate_and_persistence_is_app_served(database) -> None:
    database.execute("INSERT INTO stations (station_id,name,capacity) VALUES ('s1','One',10)")
    start = datetime(2026, 1, 1, tzinfo=UTC)
    rows = []
    for number in range(160):
        observed_at = start + timedelta(minutes=30 * number)
        bikes = (number // 2) % 9
        rows.append(
            (
                "s1",
                observed_at,
                observed_at,
                observed_at + timedelta(seconds=5),
                bikes,
                10 - bikes,
            )
        )
    with database.cursor() as cursor:
        cursor.executemany(
            """
            INSERT INTO station_availability (
                station_id,source_reported_at,source_status_updated_at,ingested_at,
                bikes_available,bikes_disabled,docks_available,docks_disabled,
                is_installed,is_renting,is_returning
            ) VALUES (%s,%s,%s,%s,%s,0,%s,0,true,true,true)
            """,
            rows,
        )
    database.commit()
    cutoff = rows[-1][1] + timedelta(minutes=10)
    dataset = build_feature_dataset(database, as_of=cutoff, label_tolerance_seconds=60)

    evaluation = evaluate_baselines(database, dataset_id=dataset.dataset_id)
    assert len(evaluation.results) == len(HORIZONS) * 3
    assert {result.status for result in evaluation.results} == {"evaluated"}
    assert all(result.test_metrics is not None for result in evaluation.results)
    assert all(
        result.train_origin_end < result.validation_origin_start
        and result.validation_origin_end < result.test_origin_start
        for result in evaluation.results
    )

    publication = publish_persistence_forecasts(database, generated_at=cutoff)
    assert publication.stations == 1
    assert publication.forecasts == len(HORIZONS)
    served = database.execute(
        """
        SELECT horizon_minutes,predicted_bikes_available,predicted_docks_available,
               source_observed_at
        FROM app_station_persistence_forecasts ORDER BY horizon_minutes
        """
    ).fetchall()
    assert [row[0] for row in served] == list(HORIZONS)
    assert all(row[1:3] == (7.0, 3.0) for row in served)
    assert all(row[3] == rows[-1][1] for row in served)
    publish_persistence_forecasts(database, generated_at=cutoff + timedelta(minutes=30))
    assert database.execute("SELECT count(*) FROM forecasts").fetchone()[0] == 10
    assert (
        database.execute(
            "SELECT count(*) FROM app_station_persistence_forecasts"
        ).fetchone()[0]
        == len(HORIZONS)
    )

    insufficient = evaluate_baselines(
        database,
        dataset_id=dataset.dataset_id,
        minimum_split_rows=1_000,
    )
    assert {result.status for result in insufficient.results} == {"insufficient_data"}
    assert all(result.validation_metrics is None for result in insufficient.results)
