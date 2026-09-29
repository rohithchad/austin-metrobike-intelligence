CREATE TABLE baseline_evaluation_runs (
    evaluation_id UUID PRIMARY KEY,
    dataset_id UUID NOT NULL REFERENCES feature_dataset_runs(dataset_id) ON DELETE CASCADE,
    evaluation_version TEXT NOT NULL,
    train_fraction DOUBLE PRECISION NOT NULL CHECK (train_fraction > 0 AND train_fraction < 1),
    validation_fraction DOUBLE PRECISION NOT NULL
        CHECK (validation_fraction > 0 AND validation_fraction < 1),
    minimum_split_rows INTEGER NOT NULL CHECK (minimum_split_rows > 0),
    minimum_history_rows INTEGER NOT NULL CHECK (minimum_history_rows > 0),
    status TEXT NOT NULL CHECK (status IN ('running', 'succeeded', 'failed')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at TIMESTAMPTZ,
    UNIQUE (
        dataset_id, evaluation_version, train_fraction, validation_fraction,
        minimum_split_rows, minimum_history_rows
    ),
    CHECK (train_fraction + validation_fraction < 1)
);

CREATE TABLE baseline_evaluation_results (
    evaluation_id UUID NOT NULL
        REFERENCES baseline_evaluation_runs(evaluation_id) ON DELETE CASCADE,
    horizon_minutes SMALLINT NOT NULL CHECK (horizon_minutes IN (30, 60, 90, 120, 180)),
    baseline_name TEXT NOT NULL
        CHECK (baseline_name IN ('persistence', 'recent_rolling_average', 'historical_same_hour')),
    status TEXT NOT NULL CHECK (status IN ('evaluated', 'insufficient_data')),
    insufficiency_reason TEXT,
    labeled_rows INTEGER NOT NULL CHECK (labeled_rows >= 0),
    train_rows INTEGER NOT NULL CHECK (train_rows >= 0),
    validation_rows INTEGER NOT NULL CHECK (validation_rows >= 0),
    test_rows INTEGER NOT NULL CHECK (test_rows >= 0),
    train_prediction_rows INTEGER NOT NULL CHECK (train_prediction_rows >= 0),
    validation_prediction_rows INTEGER NOT NULL CHECK (validation_prediction_rows >= 0),
    test_prediction_rows INTEGER NOT NULL CHECK (test_prediction_rows >= 0),
    train_origin_start TIMESTAMPTZ,
    train_origin_end TIMESTAMPTZ,
    validation_origin_start TIMESTAMPTZ,
    validation_origin_end TIMESTAMPTZ,
    test_origin_start TIMESTAMPTZ,
    test_origin_end TIMESTAMPTZ,
    validation_label_start TIMESTAMPTZ,
    validation_label_end TIMESTAMPTZ,
    test_label_start TIMESTAMPTZ,
    test_label_end TIMESTAMPTZ,
    validation_bikes_mae DOUBLE PRECISION CHECK (validation_bikes_mae >= 0),
    validation_bikes_rmse DOUBLE PRECISION CHECK (validation_bikes_rmse >= 0),
    validation_docks_mae DOUBLE PRECISION CHECK (validation_docks_mae >= 0),
    validation_docks_rmse DOUBLE PRECISION CHECK (validation_docks_rmse >= 0),
    test_bikes_mae DOUBLE PRECISION CHECK (test_bikes_mae >= 0),
    test_bikes_rmse DOUBLE PRECISION CHECK (test_bikes_rmse >= 0),
    test_docks_mae DOUBLE PRECISION CHECK (test_docks_mae >= 0),
    test_docks_rmse DOUBLE PRECISION CHECK (test_docks_rmse >= 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (evaluation_id, horizon_minutes, baseline_name),
    CHECK (
        (status = 'evaluated' AND insufficiency_reason IS NULL
            AND validation_bikes_mae IS NOT NULL AND validation_bikes_rmse IS NOT NULL
            AND validation_docks_mae IS NOT NULL AND validation_docks_rmse IS NOT NULL
            AND test_bikes_mae IS NOT NULL AND test_bikes_rmse IS NOT NULL
            AND test_docks_mae IS NOT NULL AND test_docks_rmse IS NOT NULL)
        OR
        (status = 'insufficient_data' AND insufficiency_reason IS NOT NULL
            AND validation_bikes_mae IS NULL AND validation_bikes_rmse IS NULL
            AND validation_docks_mae IS NULL AND validation_docks_rmse IS NULL
            AND test_bikes_mae IS NULL AND test_bikes_rmse IS NULL
            AND test_docks_mae IS NULL AND test_docks_rmse IS NULL)
    )
);

CREATE INDEX ix_baseline_evaluation_results_horizon
    ON baseline_evaluation_results (horizon_minutes, baseline_name, status);

ALTER TABLE forecasts
    DROP CONSTRAINT forecasts_model_version_id_station_id_forecast_for_key,
    ADD COLUMN horizon_minutes SMALLINT,
    ADD COLUMN source_observation_id BIGINT REFERENCES station_availability(id),
    ADD CONSTRAINT ck_forecasts_baseline_horizon
        CHECK (horizon_minutes IS NULL OR horizon_minutes IN (30, 60, 90, 120, 180));

CREATE INDEX ix_forecasts_model_generated
    ON forecasts (model_version_id, generated_at DESC);

CREATE UNIQUE INDEX ux_forecasts_horizon_origin
    ON forecasts (model_version_id, station_id, generated_at, horizon_minutes)
    WHERE horizon_minutes IS NOT NULL;
CREATE UNIQUE INDEX ux_forecasts_legacy_target
    ON forecasts (model_version_id, station_id, forecast_for)
    WHERE horizon_minutes IS NULL;

CREATE VIEW app_station_persistence_forecasts AS
WITH ranked AS (
    SELECT
        f.*,
        row_number() OVER (
            PARTITION BY f.station_id, f.horizon_minutes
            ORDER BY f.generated_at DESC, f.id DESC
        ) AS recency_rank
    FROM forecasts f
    JOIN model_versions m ON m.id = f.model_version_id
    WHERE m.model_name = 'station-availability-persistence'
      AND f.horizon_minutes IS NOT NULL
)
SELECT
    r.station_id,
    s.name AS station_name,
    r.horizon_minutes,
    r.generated_at,
    r.forecast_for,
    r.predicted_bikes_available,
    r.predicted_docks_available,
    a.source_reported_at AS source_observed_at,
    extract(epoch FROM r.generated_at - a.source_reported_at)::integer AS source_age_seconds,
    a.is_installed,
    a.is_renting,
    a.is_returning
FROM ranked r
JOIN stations s ON s.station_id = r.station_id
JOIN station_availability a ON a.id = r.source_observation_id
WHERE r.recency_rank = 1;

COMMENT ON VIEW app_station_persistence_forecasts IS
'Latest app-serving persistence forecasts with source observation age and operating flags.';
