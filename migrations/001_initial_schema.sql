CREATE TABLE stations (
    station_id TEXT PRIMARY KEY,
    external_id TEXT UNIQUE,
    name TEXT NOT NULL,
    latitude DOUBLE PRECISION NOT NULL,
    longitude DOUBLE PRECISION NOT NULL,
    capacity INTEGER,
    address TEXT,
    is_charging_station BOOLEAN,
    is_virtual_station BOOLEAN,
    metadata_updated_at TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE availability_snapshots (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source_status_updated_at TIMESTAMPTZ NOT NULL UNIQUE,
    source_information_updated_at TIMESTAMPTZ NOT NULL,
    source_discovery_updated_at TIMESTAMPTZ NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL,
    discovery_json JSONB NOT NULL,
    station_information_json JSONB NOT NULL,
    station_status_json JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE station_availability (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    availability_snapshot_id BIGINT NOT NULL REFERENCES availability_snapshots(id),
    station_id TEXT NOT NULL REFERENCES stations(station_id),
    source_reported_at TIMESTAMPTZ NOT NULL,
    source_status_updated_at TIMESTAMPTZ NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL,
    bikes_available INTEGER NOT NULL CHECK (bikes_available >= 0),
    bikes_disabled INTEGER NOT NULL CHECK (bikes_disabled >= 0),
    docks_available INTEGER NOT NULL CHECK (docks_available >= 0),
    docks_disabled INTEGER NOT NULL CHECK (docks_disabled >= 0),
    is_installed BOOLEAN NOT NULL,
    is_renting BOOLEAN NOT NULL,
    is_returning BOOLEAN NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (station_id, source_reported_at)
);

CREATE INDEX ix_station_availability_station_reported
    ON station_availability (station_id, source_reported_at DESC);
CREATE INDEX ix_station_availability_source_status
    ON station_availability (source_status_updated_at DESC);

CREATE TABLE historical_trips (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source_trip_id TEXT UNIQUE,
    started_at TIMESTAMPTZ NOT NULL,
    ended_at TIMESTAMPTZ NOT NULL,
    start_station_id TEXT REFERENCES stations(station_id),
    end_station_id TEXT REFERENCES stations(station_id),
    vehicle_type_id TEXT,
    duration_seconds INTEGER CHECK (duration_seconds >= 0),
    raw_trip JSONB NOT NULL DEFAULT '{}'::jsonb,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (ended_at >= started_at)
);

CREATE INDEX ix_historical_trips_started_at ON historical_trips (started_at DESC);
CREATE INDEX ix_historical_trips_start_station ON historical_trips (start_station_id, started_at DESC);

CREATE TABLE pipeline_runs (
    id UUID PRIMARY KEY,
    pipeline_name TEXT NOT NULL,
    stage TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('running', 'succeeded', 'failed', 'cancelled')),
    started_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at TIMESTAMPTZ,
    records_read BIGINT NOT NULL DEFAULT 0 CHECK (records_read >= 0),
    records_written BIGINT NOT NULL DEFAULT 0 CHECK (records_written >= 0),
    details JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (finished_at IS NULL OR finished_at >= started_at)
);

CREATE INDEX ix_pipeline_runs_pipeline_started ON pipeline_runs (pipeline_name, started_at DESC);

CREATE TABLE quality_metrics (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    pipeline_run_id UUID REFERENCES pipeline_runs(id) ON DELETE SET NULL,
    metric_name TEXT NOT NULL,
    metric_value DOUBLE PRECISION NOT NULL,
    measured_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    dimensions JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (pipeline_run_id, metric_name, measured_at)
);

CREATE INDEX ix_quality_metrics_name_measured ON quality_metrics (metric_name, measured_at DESC);

CREATE TABLE model_versions (
    id UUID PRIMARY KEY,
    model_name TEXT NOT NULL,
    version TEXT NOT NULL,
    algorithm TEXT NOT NULL,
    artifact_uri TEXT NOT NULL UNIQUE,
    training_started_at TIMESTAMPTZ NOT NULL,
    training_finished_at TIMESTAMPTZ,
    metrics JSONB NOT NULL DEFAULT '{}'::jsonb,
    parameters JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (model_name, version),
    CHECK (training_finished_at IS NULL OR training_finished_at >= training_started_at)
);

CREATE TABLE forecasts (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    model_version_id UUID NOT NULL REFERENCES model_versions(id),
    station_id TEXT NOT NULL REFERENCES stations(station_id),
    generated_at TIMESTAMPTZ NOT NULL,
    forecast_for TIMESTAMPTZ NOT NULL,
    predicted_bikes_available DOUBLE PRECISION NOT NULL CHECK (predicted_bikes_available >= 0),
    predicted_docks_available DOUBLE PRECISION CHECK (predicted_docks_available >= 0),
    lower_bound DOUBLE PRECISION CHECK (lower_bound >= 0),
    upper_bound DOUBLE PRECISION CHECK (upper_bound >= 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (model_version_id, station_id, forecast_for),
    CHECK (forecast_for >= generated_at),
    CHECK (upper_bound IS NULL OR lower_bound IS NULL OR upper_bound >= lower_bound)
);

CREATE INDEX ix_forecasts_station_time ON forecasts (station_id, forecast_for DESC);
