"""Pydantic response contracts for the MetroBike HTTP API."""

from __future__ import annotations

from datetime import datetime
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field


class APIModel(BaseModel):
    """Strict base model used by generated OpenAPI response schemas."""

    model_config = ConfigDict(extra="forbid", from_attributes=True)


class ErrorResponse(APIModel):
    detail: str


class HealthResponse(APIModel):
    status: Literal["ok"]
    database: Literal["ok"]
    checked_at: datetime
    station_observation_count: int = Field(ge=0)
    latest_source_observation_at: datetime | None
    data_freshness: Literal["fresh", "delayed", "stale", "unavailable"]


class StationSummary(APIModel):
    station_id: str
    name: str | None
    latitude: float | None
    longitude: float | None
    capacity: int | None = Field(default=None, ge=0)
    observed_at: datetime | None
    source_status_updated_at: datetime | None
    bikes_available: int | None = Field(default=None, ge=0)
    bikes_disabled: int | None = Field(default=None, ge=0)
    docks_available: int | None = Field(default=None, ge=0)
    docks_disabled: int | None = Field(default=None, ge=0)
    is_installed: bool | None
    is_renting: bool | None
    is_returning: bool | None
    operational_state: str | None
    inventory_state: str | None
    source_age_seconds: int | None = Field(default=None, ge=0)
    freshness_status: Literal["fresh", "delayed", "stale", "unavailable"]


class StationDetail(StationSummary):
    external_id: str | None
    address: str | None
    is_charging_station: bool | None
    is_virtual_station: bool | None
    metadata_updated_at: datetime | None
    observation_count: int = Field(ge=0)
    first_observed_at: datetime | None
    latest_observed_at: datetime | None


class StationListResponse(APIModel):
    total: int = Field(ge=0)
    limit: int = Field(ge=1)
    offset: int = Field(ge=0)
    items: list[StationSummary]


class Observation(APIModel):
    observation_id: int = Field(ge=1)
    station_id: str
    observed_at: datetime
    source_status_updated_at: datetime
    ingested_at: datetime
    bikes_available: int = Field(ge=0)
    bikes_disabled: int = Field(ge=0)
    docks_available: int = Field(ge=0)
    docks_disabled: int = Field(ge=0)
    is_installed: bool
    is_renting: bool
    is_returning: bool
    operational_state: str
    inventory_state: str
    interval_coverage: str


class ObservationListResponse(APIModel):
    station_id: str
    total: int = Field(ge=0)
    limit: int = Field(ge=1)
    offset: int = Field(ge=0)
    items: list[Observation]


class Forecast(APIModel):
    station_id: str
    station_name: str | None
    forecast_source: Literal["xgboost", "persistence_baseline"]
    algorithm: str
    model_version_id: UUID
    model_version: str
    horizon_minutes: Literal[30, 60, 90, 120, 180]
    generated_at: datetime
    forecast_for: datetime
    predicted_bikes_available: float = Field(ge=0)
    predicted_docks_available: float | None = Field(default=None, ge=0)
    predicted_bikes_lower: float | None = Field(default=None, ge=0)
    predicted_bikes_upper: float | None = Field(default=None, ge=0)
    predicted_docks_lower: float | None = Field(default=None, ge=0)
    predicted_docks_upper: float | None = Field(default=None, ge=0)
    bike_shortage_risk: float | None = Field(default=None, ge=0, le=1)
    dock_shortage_risk: float | None = Field(default=None, ge=0, le=1)
    shortage_threshold: int | None = Field(default=None, ge=0)
    source_observation_id: int | None = Field(default=None, ge=1)
    source_observed_at: datetime | None
    source_status_updated_at: datetime | None
    input_age_at_generation_seconds: int | None = Field(default=None, ge=0)
    forecast_age_seconds: int = Field(ge=0)
    is_stale: bool
    is_installed: bool | None
    is_renting: bool | None
    is_returning: bool | None


class ForecastListResponse(APIModel):
    total: int = Field(ge=0)
    limit: int = Field(ge=1)
    offset: int = Field(ge=0)
    items: list[Forecast]


class RecommendationItem(APIModel):
    rank: int = Field(ge=1, le=3)
    station_id: str
    name: str
    latitude: float
    longitude: float
    distance_meters: int = Field(ge=0)
    estimated_walk_minutes: int = Field(ge=0)
    estimated_arrival_at: datetime
    forecast_source: str
    forecast_horizon_minutes: int | None
    model_version: str | None
    predicted_inventory_at_arrival: float = Field(ge=0)
    risk: float = Field(ge=0, le=1)
    risk_label: str
    source_age_seconds: int = Field(ge=0)
    score: float = Field(ge=0, le=1)
    explanations: tuple[str, ...]


class RecommendationResponse(APIModel):
    status: str
    mode: Literal["pickup", "return"]
    requested_at: datetime
    nearby_station_count: int = Field(ge=0)
    eligible_station_count: int = Field(ge=0)
    recommendations: tuple[RecommendationItem, ...]
    excluded_reasons: dict[str, int]


class ModelMetric(APIModel):
    evaluation_type: Literal["baseline", "xgboost"]
    run_id: UUID
    model_version_id: UUID | None
    algorithm: str
    horizon_minutes: Literal[30, 60, 90, 120, 180]
    status: str
    insufficiency_reason: str | None
    labeled_rows: int = Field(ge=0)
    train_rows: int = Field(ge=0)
    validation_rows: int = Field(ge=0)
    test_rows: int = Field(ge=0)
    validation_bikes_mae: float | None = Field(default=None, ge=0)
    validation_bikes_rmse: float | None = Field(default=None, ge=0)
    validation_docks_mae: float | None = Field(default=None, ge=0)
    validation_docks_rmse: float | None = Field(default=None, ge=0)
    test_bikes_mae: float | None = Field(default=None, ge=0)
    test_bikes_rmse: float | None = Field(default=None, ge=0)
    test_docks_mae: float | None = Field(default=None, ge=0)
    test_docks_rmse: float | None = Field(default=None, ge=0)


class ModelMetricsResponse(APIModel):
    status: Literal["available", "unavailable"]
    items: list[ModelMetric]


class PipelineComponent(APIModel):
    component: str
    stage: str
    status: str
    started_at: datetime | None
    finished_at: datetime | None
    records_read: int | None = Field(default=None, ge=0)
    records_written: int | None = Field(default=None, ge=0)
    details: dict[str, Any]


class PipelineStatusResponse(APIModel):
    checked_at: datetime
    components: list[PipelineComponent]


MonitoringState = Literal["available", "unavailable", "stale", "insufficient_history"]


class CollectorMonitoring(APIModel):
    state: MonitoringState
    reason: str
    integrity: str | None = None
    collection_cycles: int | None = Field(default=None, ge=0)
    station_count: int | None = Field(default=None, ge=0)
    observation_count: int | None = Field(default=None, ge=0)
    validation_failure_count: int | None = Field(default=None, ge=0)
    validation_failure_counts: dict[str, int] = Field(default_factory=dict)
    latest_cycle_quality_counts: dict[str, int] = Field(default_factory=dict)
    pending_kafka_events: int | None = Field(default=None, ge=0)
    failed_kafka_events: int | None = Field(default=None, ge=0)
    oldest_pending_kafka_at: datetime | None = None
    latest_collection_at: datetime | None = None
    latest_source_at: datetime | None = None
    freshness_seconds: int | None = Field(default=None, ge=0)


class KafkaMonitoring(APIModel):
    state: MonitoringState
    reason: str
    topic: str
    partition_count: int | None = Field(default=None, ge=0)
    message_count: int | None = Field(default=None, ge=0)
    partition_end_offsets: dict[str, int]
    pending_collector_events: int | None = Field(default=None, ge=0)
    failed_collector_events: int | None = Field(default=None, ge=0)
    oldest_pending_collector_event_at: datetime | None = None


class SparkMonitoring(APIModel):
    state: MonitoringState
    reason: str
    accepted_parquet_files: int = Field(ge=0)
    quarantine_parquet_files: int = Field(ge=0)
    checkpoint_file_count: int = Field(ge=0)
    latest_checkpoint_at: datetime | None
    streaming_receipt_count: int = Field(ge=0)
    latest_database_write_at: datetime | None


class DatabaseMonitoring(APIModel):
    state: MonitoringState
    reason: str
    station_count: int = Field(ge=0)
    station_states: dict[str, int]
    observation_count: int = Field(ge=0)
    streaming_receipt_count: int = Field(ge=0)
    latest_source_observation_at: datetime | None
    latest_ingested_at: datetime | None
    latest_database_write_at: datetime | None
    source_age_seconds: int | None = Field(default=None, ge=0)
    collector_source_lag_seconds: int | None = Field(default=None, ge=0)


class ModelMonitoring(APIModel):
    state: MonitoringState
    reason: str
    registered_model_count: int = Field(ge=0)
    xgboost_model_count: int = Field(ge=0)
    latest_model_name: str | None
    latest_model_version: str | None
    latest_model_algorithm: str | None
    latest_xgboost_training_status: str | None
    latest_xgboost_completed_at: datetime | None
    forecast_count: int = Field(ge=0)


class RouteLatency(APIModel):
    route: str
    sample_count: int = Field(ge=1)
    error_count: int = Field(ge=0)
    mean_ms: float = Field(ge=0)
    p95_ms: float = Field(ge=0)
    max_ms: float = Field(ge=0)


class APILatencyMonitoring(APIModel):
    state: MonitoringState
    reason: str
    instrumented_since: datetime
    sample_count: int = Field(ge=0)
    error_count: int = Field(ge=0)
    mean_ms: float | None = Field(default=None, ge=0)
    p95_ms: float | None = Field(default=None, ge=0)
    max_ms: float | None = Field(default=None, ge=0)
    routes: list[RouteLatency]


class MonitoringResponse(APIModel):
    checked_at: datetime
    overall_state: MonitoringState
    collector: CollectorMonitoring
    kafka: KafkaMonitoring
    spark: SparkMonitoring
    database: DatabaseMonitoring
    model: ModelMonitoring
    api_latency: APILatencyMonitoring
