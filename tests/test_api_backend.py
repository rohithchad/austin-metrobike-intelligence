import os
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient
from psycopg import sql

from metrobike_intelligence.api.main import app, get_database_connection
from metrobike_intelligence.ml.baselines import publish_persistence_forecasts
from metrobike_intelligence.storage.postgres import connect, run_migrations


def test_openapi_documents_every_milestone_16_endpoint() -> None:
    schema = app.openapi()

    assert schema["info"]["title"] == "Austin MetroBike Intelligence API"
    assert {
        "/health",
        "/stations",
        "/stations/{station_id}",
        "/stations/{station_id}/observations",
        "/forecasts",
        "/recommendations",
        "/models/metrics",
        "/pipelines/status",
        "/monitoring",
    } <= set(schema["paths"])
    assert "StationDetail" in schema["components"]["schemas"]
    assert "ForecastListResponse" in schema["components"]["schemas"]
    assert "RecommendationResponse" in schema["components"]["schemas"]


def test_compose_api_uses_postgres_service_host_and_healthcheck() -> None:
    compose = (Path(__file__).parents[1] / "docker-compose.yml").read_text()

    assert "  api:" in compose
    assert 'profiles: ["api"]' in compose
    assert "@postgres:5432/metrobike" in compose
    assert '"${API_PORT:-8000}:8000"' in compose
    assert "http://localhost:8000/health" in compose
    assert "COLLECTOR_DATABASE_PATH: /var/lib/metrobike-collector/observations.sqlite3" in compose
    assert "SPARK_STATE_PATH: /var/lib/metrobike-spark" in compose
    assert "collector-data:/var/lib/metrobike-collector:ro" in compose
    assert "spark-state:/var/lib/metrobike-spark:ro" in compose


def test_health_returns_clear_error_when_database_is_unconfigured(monkeypatch) -> None:
    monkeypatch.setattr(
        "metrobike_intelligence.api.main.connect",
        lambda: (_ for _ in ()).throw(RuntimeError("DATABASE_URL missing")),
    )

    response = TestClient(app).get("/health")

    assert response.status_code == 503
    assert response.json() == {
        "detail": "PostgreSQL is unavailable or DATABASE_URL is not configured"
    }


@pytest.fixture
def database():
    url = os.getenv("POSTGRES_TEST_URL")
    if not url:
        pytest.skip("POSTGRES_TEST_URL required")
    schema = "test_api_" + uuid4().hex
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


@pytest.fixture
def api_client(database):
    now = datetime.now(UTC).replace(microsecond=0)
    database.execute(
        """
        INSERT INTO stations (
            station_id,external_id,name,latitude,longitude,capacity,address,
            is_charging_station,is_virtual_station,metadata_updated_at
        ) VALUES
            ('s1','external-1','Fresh Station',30.2672,-97.7431,10,'Congress Ave',
             false,false,%s),
            ('s2','external-2','Stale Station',31.0000,-97.0000,8,'Old Road',
             false,false,%s),
            ('s3','external-3','Metadata Only',NULL,NULL,NULL,NULL,
             NULL,NULL,%s)
        """,
        (now, now - timedelta(hours=1), now),
    )
    observation_ids = []
    for minutes_ago, bikes in ((2, 3), (1, 4)):
        observed_at = now - timedelta(minutes=minutes_ago)
        observation_ids.append(
            database.execute(
                """
                INSERT INTO station_availability (
                    station_id,source_reported_at,source_status_updated_at,ingested_at,
                    bikes_available,bikes_disabled,docks_available,docks_disabled,
                    is_installed,is_renting,is_returning
                ) VALUES ('s1',%s,%s,%s,%s,0,%s,0,true,true,true)
                RETURNING id
                """,
                (observed_at, observed_at, observed_at + timedelta(seconds=2), bikes, 10 - bikes),
            ).fetchone()[0]
        )
    stale_at = now - timedelta(hours=1)
    database.execute(
        """
        INSERT INTO station_availability (
            station_id,source_reported_at,source_status_updated_at,ingested_at,
            bikes_available,bikes_disabled,docks_available,docks_disabled,
            is_installed,is_renting,is_returning
        ) VALUES ('s2',%s,%s,%s,2,0,6,0,true,true,true)
        """,
        (stale_at, stale_at, stale_at + timedelta(seconds=2)),
    )
    dataset_id = uuid4()
    evaluation_id = uuid4()
    training_run_id = uuid4()
    pipeline_id = uuid4()
    database.execute(
        """
        INSERT INTO feature_dataset_runs (
            dataset_id,dataset_version,as_of,label_tolerance_seconds,
            source_observation_count,source_max_observed_at,feature_row_count,
            label_coverage,status,completed_at
        ) VALUES (%s,'test-v1',%s,600,3,%s,3,'{}','succeeded',%s)
        """,
        (dataset_id, now, now - timedelta(minutes=1), now),
    )
    database.execute(
        """
        INSERT INTO baseline_evaluation_runs (
            evaluation_id,dataset_id,evaluation_version,train_fraction,
            validation_fraction,minimum_split_rows,minimum_history_rows,
            status,completed_at
        ) VALUES (%s,%s,'test-v1',0.6,0.2,10,2,'succeeded',%s)
        """,
        (evaluation_id, dataset_id, now),
    )
    database.execute(
        """
        INSERT INTO baseline_evaluation_results (
            evaluation_id,horizon_minutes,baseline_name,status,insufficiency_reason,
            labeled_rows,train_rows,validation_rows,test_rows,
            train_prediction_rows,validation_prediction_rows,test_prediction_rows
        ) VALUES (%s,30,'persistence','insufficient_data','synthetic test support is low',
                  3,1,1,1,1,1,1)
        """,
        (evaluation_id,),
    )
    database.execute(
        """
        INSERT INTO xgboost_training_runs (
            training_run_id,dataset_id,training_version,status,train_fraction,
            validation_fraction,minimum_split_rows,minimum_unique_stations,
            minimum_origin_span_hours,parameters,started_at,completed_at
        ) VALUES (%s,%s,'test-v1','insufficient_data',0.6,0.2,100,10,168,'{}',%s,%s)
        """,
        (training_run_id, dataset_id, now - timedelta(seconds=2), now),
    )
    database.execute(
        """
        INSERT INTO xgboost_horizon_results (
            training_run_id,horizon_minutes,status,insufficiency_reason,labeled_rows,
            train_rows,validation_rows,test_rows,train_stations,validation_stations,
            test_stations,baseline_status
        ) VALUES (%s,30,'insufficient_data','synthetic test support is low',3,
                  1,1,1,1,1,1,'insufficient_data')
        """,
        (training_run_id,),
    )
    database.execute(
        """
        INSERT INTO pipeline_runs (
            id,pipeline_name,stage,status,started_at,finished_at,
            records_read,records_written,details
        ) VALUES (%s,'historical_trips','ingestion','succeeded',%s,%s,10,10,
                  '{"source":"official"}')
        """,
        (pipeline_id, now - timedelta(minutes=1), now),
    )
    database.commit()
    publication = publish_persistence_forecasts(database, generated_at=now)
    assert publication.stations == 2
    database.commit()

    def database_override():
        yield database

    app.dependency_overrides[get_database_connection] = database_override
    try:
        yield TestClient(app), now, observation_ids
    finally:
        app.dependency_overrides.pop(get_database_connection, None)


@pytest.mark.integration
def test_station_health_observation_and_error_endpoints(api_client) -> None:
    client, now, observation_ids = api_client

    health = client.get("/health")
    assert health.status_code == 200
    assert health.json()["station_observation_count"] == 3
    assert health.json()["data_freshness"] in {"fresh", "delayed"}

    stations = client.get("/stations", params={"limit": 1})
    assert stations.status_code == 200
    assert stations.json()["total"] == 3
    assert len(stations.json()["items"]) == 1

    station = client.get("/stations/s1")
    assert station.status_code == 200
    assert station.json()["name"] == "Fresh Station"
    assert station.json()["observation_count"] == 2
    assert station.json()["bikes_available"] == 4

    stale = client.get("/stations/s2")
    assert stale.status_code == 200
    assert stale.json()["freshness_status"] == "stale"

    unavailable = client.get("/stations/s3")
    assert unavailable.status_code == 200
    assert unavailable.json()["freshness_status"] == "unavailable"
    assert unavailable.json()["bikes_available"] is None
    assert unavailable.json()["observation_count"] == 0

    history = client.get(
        "/stations/s1/observations",
        params={"from": (now - timedelta(minutes=3)).isoformat()},
    )
    assert history.status_code == 200
    assert history.json()["total"] == 2
    assert history.json()["items"][0]["observation_id"] == observation_ids[-1]

    assert client.get("/stations/missing").status_code == 404
    assert client.get("/stations/missing/observations").status_code == 404
    reversed_window = client.get(
        "/stations/s1/observations",
        params={"from": now.isoformat(), "to": (now - timedelta(hours=1)).isoformat()},
    )
    assert reversed_window.status_code == 422
    assert client.get("/stations", params={"limit": 0}).status_code == 422


@pytest.mark.integration
def test_forecasts_recommendations_metrics_and_pipeline_endpoints(api_client) -> None:
    client, now, _ = api_client

    forecasts = client.get(
        "/forecasts",
        params={"station_id": "s1", "forecast_source": "persistence_baseline"},
    )
    assert forecasts.status_code == 200
    assert forecasts.json()["total"] == 5
    assert {item["horizon_minutes"] for item in forecasts.json()["items"]} == {
        30,
        60,
        90,
        120,
        180,
    }
    assert all(
        item["forecast_source"] == "persistence_baseline" for item in forecasts.json()["items"]
    )
    assert all(item["model_version"] for item in forecasts.json()["items"])
    assert all(item["source_status_updated_at"] for item in forecasts.json()["items"])
    empty_page = client.get(
        "/forecasts",
        params={"station_id": "s1", "offset": 100},
    )
    assert empty_page.status_code == 200
    assert empty_page.json()["total"] == 5
    assert empty_page.json()["items"] == []
    no_forecast = client.get("/forecasts", params={"station_id": "s3"})
    assert no_forecast.status_code == 200
    assert no_forecast.json() == {"total": 0, "limit": 100, "offset": 0, "items": []}
    assert client.get("/forecasts", params={"station_id": "missing"}).status_code == 404
    valid_horizon = client.get("/forecasts", params={"horizon_minutes": 30})
    assert valid_horizon.status_code == 200
    assert all(item["horizon_minutes"] == 30 for item in valid_horizon.json()["items"])
    assert client.get("/forecasts", params={"horizon_minutes": 45}).status_code == 422

    pickup = client.get(
        "/recommendations",
        params={
            "latitude": 30.2672,
            "longitude": -97.7431,
            "mode": "pickup",
            "requested_at": now.isoformat(),
        },
    )
    assert pickup.status_code == 200
    assert pickup.json()["status"] == "ok"
    assert pickup.json()["recommendations"][0]["forecast_source"] == "persistence_baseline"

    stale = client.get(
        "/recommendations",
        params={
            "latitude": 31.0,
            "longitude": -97.0,
            "mode": "return",
            "requested_at": now.isoformat(),
            "max_distance_meters": 100,
        },
    )
    assert stale.status_code == 200
    assert stale.json()["status"] == "stale_inventory"
    assert stale.json()["recommendations"] == []

    metrics = client.get("/models/metrics")
    assert metrics.status_code == 200
    assert metrics.json()["status"] == "available"
    assert {item["evaluation_type"] for item in metrics.json()["items"]} == {
        "baseline",
        "xgboost",
    }
    assert all(item["status"] == "insufficient_data" for item in metrics.json()["items"])
    assert all(item["test_bikes_mae"] is None for item in metrics.json()["items"])

    pipelines = client.get("/pipelines/status")
    assert pipelines.status_code == 200
    components = {item["component"]: item for item in pipelines.json()["components"]}
    assert components["historical_trips"]["status"] == "succeeded"
    assert components["feature_dataset"]["status"] == "succeeded"
    assert components["xgboost_training"]["status"] == "insufficient_data"
    assert components["station_observations"]["records_written"] == 3


@pytest.mark.integration
def test_monitoring_endpoint_exposes_real_database_and_instrumented_latency(
    api_client, monkeypatch
) -> None:
    client, _, _ = api_client
    monkeypatch.delenv("COLLECTOR_DATABASE_PATH", raising=False)
    monkeypatch.delenv("KAFKA_BOOTSTRAP_SERVERS", raising=False)
    monkeypatch.delenv("SPARK_STATE_PATH", raising=False)

    response = client.get("/monitoring")

    assert response.status_code == 200
    assert "app;dur=" in response.headers["server-timing"]
    payload = response.json()
    assert payload["collector"]["state"] == "unavailable"
    assert payload["kafka"]["state"] == "unavailable"
    assert payload["spark"]["state"] == "unavailable"
    assert payload["database"]["observation_count"] == 3
    assert payload["database"]["station_count"] == 3
    assert payload["model"]["state"] == "insufficient_history"
    assert payload["api_latency"]["state"] == "available"
    assert payload["api_latency"]["sample_count"] >= 1
