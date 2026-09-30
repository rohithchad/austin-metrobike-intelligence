import os
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient
from psycopg import sql

from metrobike_intelligence.api.main import app, get_database_connection
from metrobike_intelligence.ml.baselines import publish_persistence_forecasts
from metrobike_intelligence.recommendations import (
    DISTANCE_WEIGHT,
    FRESHNESS_WEIGHT,
    INVENTORY_WEIGHT,
    RISK_WEIGHT,
    ForecastEstimate,
    RecommendationMode,
    StationCandidate,
    estimate_walking_trip,
    haversine_distance_meters,
    load_recommendation_candidates,
    recommend_stations,
)
from metrobike_intelligence.storage.postgres import connect, run_migrations

NOW = datetime(2026, 9, 29, 12, 0, tzinfo=UTC)
USER_LATITUDE = 30.2672
USER_LONGITUDE = -97.7431


def candidate(
    station_id: str,
    *,
    latitude_offset: float = 0.001,
    bikes: int = 4,
    docks: int = 6,
    source_age_seconds: int = 20,
    observation_count: int = 4,
    is_installed: bool = True,
    is_renting: bool = True,
    is_returning: bool = True,
    forecasts: tuple[ForecastEstimate, ...] = (),
) -> StationCandidate:
    return StationCandidate(
        station_id=station_id,
        name=f"Station {station_id}",
        latitude=USER_LATITUDE + latitude_offset,
        longitude=USER_LONGITUDE,
        observation_id=int(station_id.removeprefix("s")),
        source_status_updated_at=NOW - timedelta(seconds=source_age_seconds),
        bikes_available=bikes,
        docks_available=docks,
        is_installed=is_installed,
        is_renting=is_renting,
        is_returning=is_returning,
        observation_count=observation_count,
        forecasts=forecasts,
    )


def test_distance_and_walking_estimate_are_realistic_and_deterministic() -> None:
    distance = haversine_distance_meters(30.2672, -97.7431, 30.2772, -97.7431)
    route_distance, minutes = estimate_walking_trip(distance)

    assert distance == pytest.approx(1_111.95, rel=0.01)
    assert route_distance == pytest.approx(distance * 1.2)
    assert minutes == 16


def test_recommendation_weights_prioritize_distance_and_sum_to_one() -> None:
    assert DISTANCE_WEIGHT == 0.49
    assert (DISTANCE_WEIGHT + RISK_WEIGHT + INVENTORY_WEIGHT + FRESHNESS_WEIGHT) == 1.0

    result = recommend_stations(
        (candidate("s1", latitude_offset=0.001),),
        user_latitude=USER_LATITUDE,
        user_longitude=USER_LONGITUDE,
        mode="pickup",
        requested_at=NOW,
    )

    assert "distance 49%, risk 26%, inventory 18%, and freshness 7%" in (
        result.recommendations[0].explanations[-1]
    )


def test_pickup_returns_top_three_with_model_and_labeled_baselines() -> None:
    model_station = candidate(
        "s1",
        latitude_offset=0.009,
        bikes=2,
        forecasts=(
            ForecastEstimate(
                horizon_minutes=30,
                source="xgboost",
                generated_at=NOW - timedelta(seconds=10),
                source_observation_id=1,
                predicted_bikes=7.0,
                predicted_docks=3.0,
                bike_shortage_risk=0.04,
                dock_shortage_risk=0.3,
                model_version="xgb-test-v1",
            ),
        ),
    )
    stations = (
        model_station,
        candidate("s2", latitude_offset=0.002, bikes=4),
        candidate("s3", latitude_offset=0.003, bikes=3),
        candidate("s4", latitude_offset=0.004, bikes=2),
        candidate("s5", is_renting=False),
        candidate("s6", source_age_seconds=181),
        candidate("s7", observation_count=1),
        candidate("s8", bikes=0),
        candidate("s9", is_installed=False),
    )

    result = recommend_stations(
        stations,
        user_latitude=USER_LATITUDE,
        user_longitude=USER_LONGITUDE,
        mode=RecommendationMode.PICKUP,
        requested_at=NOW,
    )

    assert result.status == "ok"
    assert len(result.recommendations) == 3
    assert [item.rank for item in result.recommendations] == [1, 2, 3]
    assert "s1" in {item.station_id for item in result.recommendations}
    xgboost = next(item for item in result.recommendations if item.station_id == "s1")
    assert xgboost.forecast_source == "xgboost"
    assert xgboost.forecast_horizon_minutes == 30
    assert xgboost.predicted_inventory_at_arrival == 7.0
    assert xgboost.risk_label == "bike_shortage_risk"
    assert any("XGBoost" in explanation for explanation in xgboost.explanations)
    assert all(item.explanations for item in result.recommendations)
    assert result.excluded_reasons == {
        "insufficient_observations": 1,
        "predicted_unavailable_at_arrival": 1,
        "stale_inventory": 1,
        "station_not_installed": 1,
        "station_not_renting": 1,
    }


def test_return_uses_docks_and_full_station_risk() -> None:
    station = candidate(
        "s1",
        latitude_offset=0.012,
        forecasts=(
            ForecastEstimate(
                horizon_minutes=30,
                source="xgboost",
                generated_at=NOW,
                source_observation_id=1,
                predicted_bikes=9,
                predicted_docks=1.25,
                bike_shortage_risk=0.01,
                dock_shortage_risk=0.72,
                model_version="xgb-test-v1",
            ),
        ),
    )

    result = recommend_stations(
        (station, candidate("s2", is_returning=False)),
        user_latitude=USER_LATITUDE,
        user_longitude=USER_LONGITUDE,
        mode="return",
        requested_at=NOW,
    )

    recommendation = result.recommendations[0]
    assert recommendation.predicted_inventory_at_arrival == 1.25
    assert recommendation.risk == 0.72
    assert recommendation.risk_label == "full_station_risk"
    assert result.excluded_reasons == {"station_not_returning": 1}


@pytest.mark.parametrize(
    ("station", "kwargs", "status"),
    [
        (candidate("s1", latitude_offset=0.03), {}, "no_nearby_stations"),
        (candidate("s1", source_age_seconds=181), {}, "stale_inventory"),
        (candidate("s1", observation_count=1), {}, "insufficient_observations"),
        (
            candidate("s1", latitude_offset=0.15),
            {"max_distance_meters": 25_000},
            "forecast_horizon_unsupported",
        ),
    ],
)
def test_empty_results_explain_the_limiting_condition(
    station: StationCandidate, kwargs: dict, status: str
) -> None:
    result = recommend_stations(
        (station,),
        user_latitude=USER_LATITUDE,
        user_longitude=USER_LONGITUDE,
        mode="pickup",
        requested_at=NOW,
        **kwargs,
    )

    assert result.status == status
    assert result.recommendations == ()


def test_invalid_or_unsupported_forecast_falls_back_to_explicit_persistence() -> None:
    station = candidate(
        "s1",
        latitude_offset=0.012,
        bikes=5,
        forecasts=(
            ForecastEstimate(
                horizon_minutes=30,
                source="xgboost",
                generated_at=NOW - timedelta(seconds=181),
                source_observation_id=999,
                predicted_bikes=0,
                predicted_docks=10,
            ),
            ForecastEstimate(
                horizon_minutes=45,
                source="xgboost",
                generated_at=NOW,
                source_observation_id=1,
                predicted_bikes=0,
                predicted_docks=10,
            ),
        ),
    )

    result = recommend_stations(
        (station,),
        user_latitude=USER_LATITUDE,
        user_longitude=USER_LONGITUDE,
        mode="pickup",
        requested_at=NOW,
    )

    recommendation = result.recommendations[0]
    assert recommendation.forecast_source == "persistence_baseline"
    assert recommendation.forecast_horizon_minutes is None
    assert recommendation.predicted_inventory_at_arrival == 5
    assert "explicit persistence baseline" in recommendation.explanations[1]


def test_recommendation_api_returns_ranked_result(monkeypatch) -> None:
    def database_override():
        yield object()

    monkeypatch.setattr(
        "metrobike_intelligence.api.main.load_recommendation_candidates",
        lambda connection, requested_at: (candidate("s1"),),
    )
    app.dependency_overrides[get_database_connection] = database_override
    try:
        response = TestClient(app).get(
            "/recommendations",
            params={
                "latitude": USER_LATITUDE,
                "longitude": USER_LONGITUDE,
                "mode": "pickup",
                "requested_at": NOW.isoformat(),
            },
        )
    finally:
        app.dependency_overrides.pop(get_database_connection, None)

    assert response.status_code == 200
    payload = response.json()
    assert payload["status"] == "ok"
    assert payload["recommendations"][0]["station_id"] == "s1"
    assert payload["recommendations"][0]["forecast_source"] == "persistence_baseline"


@pytest.fixture
def database():
    url = os.getenv("POSTGRES_TEST_URL")
    if not url:
        pytest.skip("POSTGRES_TEST_URL required")
    schema = "test_recommendations_" + uuid4().hex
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
def test_database_candidates_use_versioned_persistence_forecasts(database) -> None:
    database.execute(
        """
        INSERT INTO stations (station_id,name,latitude,longitude,capacity)
        VALUES ('db1','Database Station',%s,%s,10)
        """,
        (USER_LATITUDE + 0.012, USER_LONGITUDE),
    )
    for number in range(2):
        observed_at = NOW - timedelta(minutes=2 - number)
        database.execute(
            """
            INSERT INTO station_availability (
                station_id,source_reported_at,source_status_updated_at,ingested_at,
                bikes_available,bikes_disabled,docks_available,docks_disabled,
                is_installed,is_renting,is_returning
            ) VALUES ('db1',%s,%s,%s,6,0,4,0,true,true,true)
            """,
            (observed_at, observed_at, observed_at),
        )
    database.commit()
    publish_persistence_forecasts(database, generated_at=NOW)

    candidates = load_recommendation_candidates(database, requested_at=NOW)
    result = recommend_stations(
        candidates,
        user_latitude=USER_LATITUDE,
        user_longitude=USER_LONGITUDE,
        mode="pickup",
        requested_at=NOW,
    )

    assert len(candidates) == 1
    assert len(candidates[0].forecasts) == 5
    recommendation = result.recommendations[0]
    assert recommendation.forecast_source == "persistence_baseline"
    assert recommendation.forecast_horizon_minutes == 30
    assert recommendation.predicted_inventory_at_arrival == 6
