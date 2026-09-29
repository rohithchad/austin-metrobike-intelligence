import os

import pytest

from metrobike_intelligence.storage.postgres import connect, migration_files, run_migrations


def test_missing_migrations_fail_loudly(monkeypatch, tmp_path):
    monkeypatch.setattr("metrobike_intelligence.storage.postgres.MIGRATIONS_DIRECTORY", tmp_path)
    with pytest.raises(RuntimeError, match="No migrations found"):
        run_migrations(None)


def test_initial_migration_defines_required_domains() -> None:
    migrations = "\n".join(path.read_text() for path in migration_files())
    for table in (
        "stations",
        "availability_snapshots",
        "station_availability",
        "historical_trips",
        "historical_trip_ingestion_state",
        "historical_trip_rejections",
        "pipeline_runs",
        "quality_metrics",
        "model_versions",
        "forecasts",
        "feature_dataset_runs",
        "station_forecast_features",
        "baseline_evaluation_runs",
        "baseline_evaluation_results",
        "xgboost_training_runs",
        "xgboost_horizon_results",
    ):
        assert f"CREATE TABLE {table}" in migrations


@pytest.mark.integration
def test_migrations_connect_and_are_idempotent() -> None:
    database_url = os.getenv("POSTGRES_TEST_URL")
    if not database_url:
        pytest.skip("POSTGRES_TEST_URL is required for PostgreSQL integration testing")
    with connect(database_url) as connection:
        run_migrations(connection)
        assert run_migrations(connection) == []
        tables = {
            row[0]
            for row in connection.execute(
                "SELECT tablename FROM pg_tables WHERE schemaname = 'public'"
            ).fetchall()
        }
        assert {
            "stations",
            "station_availability",
            "historical_trips",
            "historical_trip_ingestion_state",
            "historical_trip_rejections",
            "forecasts",
            "feature_dataset_runs",
            "station_forecast_features",
            "baseline_evaluation_runs",
            "baseline_evaluation_results",
            "xgboost_training_runs",
            "xgboost_horizon_results",
            "schema_migrations",
        } <= tables
        views = {
            row[0]
            for row in connection.execute(
                "SELECT viewname FROM pg_views WHERE schemaname = 'public'"
            ).fetchall()
        }
        assert "app_station_persistence_forecasts" in views
        assert "app_station_xgboost_forecasts" in views
