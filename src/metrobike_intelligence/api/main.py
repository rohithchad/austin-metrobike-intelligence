"""FastAPI backend for genuine Austin MetroBike data and forecasts."""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import asdict
from datetime import UTC, datetime
from typing import Annotated, Literal

import psycopg
from fastapi import Depends, FastAPI, HTTPException, Path, Query, Request
from fastapi.responses import JSONResponse

from metrobike_intelligence.api import repository
from metrobike_intelligence.api.monitoring import (
    APILatencyTracker,
    RequestTimer,
    build_monitoring_snapshot,
)
from metrobike_intelligence.api.schemas import (
    ErrorResponse,
    ForecastListResponse,
    HealthResponse,
    ModelMetricsResponse,
    MonitoringResponse,
    ObservationListResponse,
    PipelineStatusResponse,
    RecommendationResponse,
    StationDetail,
    StationListResponse,
)
from metrobike_intelligence.logging import configure_logging
from metrobike_intelligence.recommendations import (
    DEFAULT_MAX_DISTANCE_METERS,
    RecommendationMode,
    load_recommendation_candidates,
    recommend_stations,
)
from metrobike_intelligence.storage.postgres import connect

configure_logging()
api_latency_tracker = APILatencyTracker()

DATABASE_ERROR_RESPONSE = {503: {"model": ErrorResponse}}
NOT_FOUND_RESPONSE = {404: {"model": ErrorResponse}, **DATABASE_ERROR_RESPONSE}
SUPPORTED_FORECAST_HORIZONS = frozenset({30, 60, 90, 120, 180})

app = FastAPI(
    title="Austin MetroBike Intelligence API",
    summary="Observed station availability and honest multi-horizon forecast serving.",
    description=(
        "Read-only API over genuine Austin MetroBike PostgreSQL records. Inventory responses "
        "retain source freshness, and forecast responses identify learned versus persistence "
        "estimates without fabricating unavailable model output."
    ),
    version="0.3.0",
    openapi_tags=[
        {"name": "operations", "description": "Service and pipeline health."},
        {"name": "stations", "description": "Station metadata and observed inventory."},
        {"name": "forecasts", "description": "Versioned model and baseline output."},
        {"name": "recommendations", "description": "Arrival-aware pickup and return ranking."},
        {"name": "models", "description": "Recorded evaluation evidence."},
    ],
)


def get_database_connection() -> Iterator[psycopg.Connection]:
    """Open one read-only request connection or return an explicit service error."""
    try:
        connection = connect()
    except (psycopg.Error, RuntimeError) as error:
        raise HTTPException(
            status_code=503,
            detail="PostgreSQL is unavailable or DATABASE_URL is not configured",
        ) from error
    try:
        yield connection
    finally:
        connection.close()


DatabaseConnection = Annotated[psycopg.Connection, Depends(get_database_connection)]
StationId = Annotated[str, Path(min_length=1, max_length=128)]


@app.middleware("http")
async def record_api_latency(request: Request, call_next):
    """Measure actual in-process latency without persisting request contents."""
    timer = RequestTimer()
    status_code = 500
    try:
        response = await call_next(request)
        status_code = response.status_code
        response.headers["Server-Timing"] = f"app;dur={timer.elapsed_ms:.3f}"
        return response
    finally:
        route = request.scope.get("route")
        route_name = getattr(route, "path", request.url.path)
        api_latency_tracker.observe(route_name, status_code, timer.elapsed_ms)


@app.exception_handler(psycopg.Error)
async def database_query_error(_: Request, __: psycopg.Error) -> JSONResponse:
    """Prevent database implementation details or credentials from leaking to callers."""
    return JSONResponse(status_code=503, content={"detail": "PostgreSQL query failed"})


@app.get(
    "/health",
    response_model=HealthResponse,
    responses=DATABASE_ERROR_RESPONSE,
    tags=["operations"],
    summary="Check API and PostgreSQL health",
)
def health(connection: DatabaseConnection) -> HealthResponse:
    """Verify database connectivity and report truthful observation freshness."""
    return HealthResponse.model_validate(repository.fetch_health(connection))


@app.get(
    "/stations",
    response_model=StationListResponse,
    responses=DATABASE_ERROR_RESPONSE,
    tags=["stations"],
    summary="List stations and latest observed availability",
)
def stations(
    connection: DatabaseConnection,
    limit: Annotated[int, Query(ge=1, le=200)] = 100,
    offset: Annotated[int, Query(ge=0)] = 0,
    operational_only: bool = False,
) -> StationListResponse:
    """List genuine station metadata with nullable current-observation fields."""
    return StationListResponse.model_validate(
        repository.fetch_stations(
            connection,
            limit=limit,
            offset=offset,
            operational_only=operational_only,
        )
    )


@app.get(
    "/stations/{station_id}",
    response_model=StationDetail,
    responses=NOT_FOUND_RESPONSE,
    tags=["stations"],
    summary="Get one station",
)
def station_detail(station_id: StationId, connection: DatabaseConnection) -> StationDetail:
    """Return station metadata, latest observed inventory, freshness, and coverage."""
    result = repository.fetch_station(connection, station_id)
    if result is None:
        raise HTTPException(status_code=404, detail=f"Station {station_id!r} was not found")
    return StationDetail.model_validate(result)


@app.get(
    "/stations/{station_id}/observations",
    response_model=ObservationListResponse,
    responses=NOT_FOUND_RESPONSE,
    tags=["stations"],
    summary="List historical station observations",
)
def station_observations(
    station_id: StationId,
    connection: DatabaseConnection,
    start_at: Annotated[datetime | None, Query(alias="from")] = None,
    end_at: Annotated[datetime | None, Query(alias="to")] = None,
    limit: Annotated[int, Query(ge=1, le=1_000)] = 100,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> ObservationListResponse:
    """Return observed inventory events only; gaps are not forward-filled."""
    if not repository.station_exists(connection, station_id):
        raise HTTPException(status_code=404, detail=f"Station {station_id!r} was not found")
    _require_timezone(start_at, "from")
    _require_timezone(end_at, "to")
    if start_at is not None and end_at is not None and start_at > end_at:
        raise HTTPException(status_code=422, detail="from must be before or equal to to")
    return ObservationListResponse.model_validate(
        repository.fetch_observations(
            connection,
            station_id=station_id,
            start_at=start_at,
            end_at=end_at,
            limit=limit,
            offset=offset,
        )
    )


@app.get(
    "/forecasts",
    response_model=ForecastListResponse,
    responses=NOT_FOUND_RESPONSE,
    tags=["forecasts"],
    summary="List latest station forecasts",
)
def forecasts(
    connection: DatabaseConnection,
    station_id: Annotated[str | None, Query(min_length=1, max_length=128)] = None,
    horizon_minutes: int | None = None,
    forecast_source: Literal["xgboost", "persistence_baseline"] | None = None,
    limit: Annotated[int, Query(ge=1, le=1_000)] = 100,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> ForecastListResponse:
    """Expose genuine stored forecasts with model lineage, risk, and staleness."""
    if horizon_minutes is not None and horizon_minutes not in SUPPORTED_FORECAST_HORIZONS:
        raise HTTPException(
            status_code=422,
            detail="horizon_minutes must be one of 30, 60, 90, 120, or 180",
        )
    if station_id is not None and not repository.station_exists(connection, station_id):
        raise HTTPException(status_code=404, detail=f"Station {station_id!r} was not found")
    return ForecastListResponse.model_validate(
        repository.fetch_forecasts(
            connection,
            station_id=station_id,
            horizon_minutes=horizon_minutes,
            forecast_source=forecast_source,
            limit=limit,
            offset=offset,
        )
    )


@app.get(
    "/recommendations",
    response_model=RecommendationResponse,
    responses=DATABASE_ERROR_RESPONSE,
    tags=["recommendations"],
    summary="Rank pickup or return stations for walking arrival",
)
def recommendations(
    connection: DatabaseConnection,
    latitude: Annotated[float, Query(ge=-90, le=90)],
    longitude: Annotated[float, Query(ge=-180, le=180)],
    mode: RecommendationMode,
    max_distance_meters: Annotated[float, Query(gt=0, le=10_000)] = (DEFAULT_MAX_DISTANCE_METERS),
    requested_at: datetime | None = None,
) -> RecommendationResponse:
    """Rank at most three fresh, operational stations using existing forecast services."""
    evaluation_time = requested_at or datetime.now(UTC)
    _require_timezone(evaluation_time, "requested_at")
    candidates = load_recommendation_candidates(connection, requested_at=evaluation_time)
    result = recommend_stations(
        candidates,
        user_latitude=latitude,
        user_longitude=longitude,
        mode=mode,
        requested_at=evaluation_time,
        max_distance_meters=max_distance_meters,
    )
    return RecommendationResponse.model_validate(asdict(result))


@app.get(
    "/models/metrics",
    response_model=ModelMetricsResponse,
    responses=DATABASE_ERROR_RESPONSE,
    tags=["models"],
    summary="Get latest recorded baseline and XGBoost metrics",
)
def model_metrics(connection: DatabaseConnection) -> ModelMetricsResponse:
    """Return recorded evaluation facts; insufficient results retain null metrics."""
    return ModelMetricsResponse.model_validate(repository.fetch_model_metrics(connection))


@app.get(
    "/pipelines/status",
    response_model=PipelineStatusResponse,
    responses=DATABASE_ERROR_RESPONSE,
    tags=["operations"],
    summary="Get latest pipeline component status",
)
def pipeline_status(connection: DatabaseConnection) -> PipelineStatusResponse:
    """Report latest durable run records and observation persistence state."""
    return PipelineStatusResponse.model_validate(repository.fetch_pipeline_status(connection))


@app.get(
    "/monitoring",
    response_model=MonitoringResponse,
    responses=DATABASE_ERROR_RESPONSE,
    tags=["operations"],
    summary="Get collector, streaming, persistence, model, and API monitoring",
)
def monitoring(connection: DatabaseConnection) -> MonitoringResponse:
    """Combine durable facts with read-only runtime probes and explicit unavailable states."""
    return MonitoringResponse.model_validate(
        build_monitoring_snapshot(connection, api_latency_tracker)
    )


def _require_timezone(value: datetime | None, field_name: str) -> None:
    if value is not None and value.tzinfo is None:
        raise HTTPException(status_code=422, detail=f"{field_name} must include a timezone")
