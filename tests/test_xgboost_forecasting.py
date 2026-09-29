import json
import os
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import numpy as np
import pytest
from psycopg import sql

from metrobike_intelligence.ml.baselines import evaluate_baselines
from metrobike_intelligence.ml.features import HORIZONS, build_feature_dataset
from metrobike_intelligence.ml.xgboost_forecasting import (
    FeatureExample,
    TrainingPolicy,
    bound_inventory_prediction,
    chronological_split,
    prediction_interval,
    publish_xgboost_forecasts,
    shortage_risk,
    train_xgboost_models,
)
from metrobike_intelligence.storage.postgres import connect, run_migrations


def example(number: int) -> FeatureExample:
    feature_at = datetime(2026, 1, 1, tzinfo=UTC) + timedelta(hours=number)
    return FeatureExample(
        source_observation_id=number,
        station_id=f"s{number % 3}",
        feature_at=feature_at,
        forecast_created_at=feature_at + timedelta(seconds=5),
        values=(float(number),),
        observed_capacity=10,
        bikes_disabled=0,
        docks_disabled=0,
        label_at=feature_at + timedelta(minutes=30),
        label_bikes=float(number),
        label_docks=float(10 - number),
    )


def test_split_bounds_intervals_and_shortage_risk_are_deterministic() -> None:
    policy = TrainingPolicy(
        minimum_split_rows=1,
        minimum_unique_stations=1,
        minimum_origin_span_hours=0,
    )
    split = chronological_split(list(reversed([example(number) for number in range(10)])), policy)
    assert [row.source_observation_id for row in split.train] == list(range(6))
    assert [row.source_observation_id for row in split.validation] == [6, 7]
    assert [row.source_observation_id for row in split.test] == [8, 9]

    bikes, docks, usable = bound_inventory_prediction(
        12,
        8,
        observed_capacity=12,
        bikes_disabled=1,
        docks_disabled=1,
    )
    assert usable == 10
    assert bikes + docks == pytest.approx(10)
    assert bikes >= 0 and docks >= 0
    assert prediction_interval(1, 2, usable) == (0, 4.92)
    assert shortage_risk(0.5, 0, threshold=1) == 1
    assert shortage_risk(5, 0, threshold=1) == 0
    assert 0 < shortage_risk(2, 1, threshold=1) < 1


class FakeRegressor:
    def __init__(self, _: dict[str, object] | None = None) -> None:
        self.mean = 0.0
        self.best_iteration = 2

    def fit(self, features, labels, **kwargs):
        del features, kwargs
        self.mean = float(np.mean(labels))
        return self

    def predict(self, features):
        return np.full(len(features), self.mean)

    def save_model(self, path) -> None:
        path.write_text(json.dumps({"mean": self.mean}))


def load_fake_model(path):
    model = FakeRegressor()
    model.mean = float(json.loads(path.read_text())["mean"])
    return model


@pytest.fixture
def database():
    url = os.getenv("POSTGRES_TEST_URL")
    if not url:
        pytest.skip("POSTGRES_TEST_URL required")
    schema = "test_xgboost_" + uuid4().hex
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
def test_training_versioning_baseline_comparison_and_inference(database, tmp_path) -> None:
    database.execute("INSERT INTO stations (station_id,name,capacity) VALUES ('s1','One',10)")
    start = datetime(2026, 1, 1, tzinfo=UTC)
    observations = []
    for number in range(80):
        observed_at = start + timedelta(minutes=30 * number)
        bikes = (number // 2) % 9
        observations.append(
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
            observations,
        )
    database.commit()
    cutoff = observations[-1][1] + timedelta(minutes=10)
    dataset = build_feature_dataset(database, as_of=cutoff, label_tolerance_seconds=60)
    baseline = evaluate_baselines(database, dataset_id=dataset.dataset_id, minimum_split_rows=1)

    policy = TrainingPolicy(
        minimum_split_rows=3,
        minimum_unique_stations=1,
        minimum_origin_span_hours=0,
    )
    result = train_xgboost_models(
        database,
        dataset_id=dataset.dataset_id,
        artifact_root=tmp_path,
        policy=policy,
        parameters={"n_estimators": 5, "early_stopping_rounds": 2},
        estimator_factory=FakeRegressor,
    )
    assert result.status == "succeeded"
    assert result.model_version_id is not None
    assert {row.horizon_minutes for row in result.horizons} == set(HORIZONS)
    assert all(row.status == "trained" for row in result.horizons)
    assert all(row.validation_metrics is not None for row in result.horizons)
    assert all(row.test_metrics is not None for row in result.horizons)
    assert all(row.baseline.evaluation_id == baseline.evaluation_id for row in result.horizons)
    assert database.execute("SELECT count(*) FROM model_versions").fetchone()[0] == 1
    assert database.execute("SELECT count(*) FROM xgboost_horizon_results").fetchone()[0] == 5
    manifest = json.loads((tmp_path / str(result.model_version_id) / "manifest.json").read_text())
    assert set(manifest["models"]) == {str(horizon) for horizon in HORIZONS}
    assert len(list((tmp_path / str(result.model_version_id)).glob("*.json"))) == 11

    inference = publish_xgboost_forecasts(
        database,
        model_version_id=result.model_version_id,
        dataset_id=dataset.dataset_id,
        generated_at=cutoff,
        model_loader=load_fake_model,
    )
    assert inference.stations == 1
    assert inference.forecasts == 5
    forecasts = database.execute(
        """
        SELECT predicted_bikes_available,predicted_docks_available,
               predicted_bikes_lower,predicted_bikes_upper,
               predicted_docks_lower,predicted_docks_upper,
               bike_shortage_risk,dock_shortage_risk,shortage_threshold
        FROM app_station_xgboost_forecasts ORDER BY horizon_minutes
        """
    ).fetchall()
    assert len(forecasts) == 5
    for row in forecasts:
        assert row[0] >= 0 and row[1] >= 0 and row[0] + row[1] <= 10
        assert 0 <= row[2] <= row[3] <= 10
        assert 0 <= row[4] <= row[5] <= 10
        assert 0 <= row[6] <= 1 and 0 <= row[7] <= 1
        assert row[8] == 1


@pytest.mark.integration
def test_insufficient_all_horizon_gate_registers_no_model(database, tmp_path) -> None:
    database.execute("INSERT INTO stations (station_id,name,capacity) VALUES ('s1','One',10)")
    observed_at = datetime(2026, 1, 1, tzinfo=UTC)
    database.execute(
        """
        INSERT INTO station_availability (
            station_id,source_reported_at,source_status_updated_at,ingested_at,
            bikes_available,bikes_disabled,docks_available,docks_disabled,
            is_installed,is_renting,is_returning
        ) VALUES ('s1',%s,%s,%s,5,0,5,0,true,true,true)
        """,
        (observed_at, observed_at, observed_at + timedelta(seconds=5)),
    )
    database.commit()
    dataset = build_feature_dataset(database, as_of=observed_at + timedelta(minutes=1))
    result = train_xgboost_models(
        database,
        dataset_id=dataset.dataset_id,
        artifact_root=tmp_path,
        estimator_factory=lambda _: pytest.fail("estimator must not be created"),
    )
    assert result.status == "insufficient_data"
    assert result.model_version_id is None
    assert all(row.status == "insufficient_data" for row in result.horizons)
    assert database.execute("SELECT count(*) FROM model_versions").fetchone()[0] == 0
    assert list(tmp_path.iterdir()) == []
