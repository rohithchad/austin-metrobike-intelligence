from datetime import UTC, datetime

from fastapi.testclient import TestClient

from metrobike_intelligence.api import repository
from metrobike_intelligence.api.main import app, get_database_connection


def test_health_endpoint(monkeypatch) -> None:
    checked_at = datetime(2026, 9, 29, tzinfo=UTC)

    def database_override():
        yield object()

    monkeypatch.setattr(
        repository,
        "fetch_health",
        lambda connection: {
            "status": "ok",
            "database": "ok",
            "checked_at": checked_at,
            "station_observation_count": 2,
            "latest_source_observation_at": checked_at,
            "data_freshness": "fresh",
        },
    )
    app.dependency_overrides[get_database_connection] = database_override
    try:
        response = TestClient(app).get("/health")
    finally:
        app.dependency_overrides.pop(get_database_connection, None)

    assert response.status_code == 200
    assert response.json()["status"] == "ok"
    assert response.json()["database"] == "ok"
    assert response.json()["station_observation_count"] == 2
