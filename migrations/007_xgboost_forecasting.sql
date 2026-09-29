CREATE TABLE xgboost_training_runs (
    training_run_id UUID PRIMARY KEY,
    dataset_id UUID NOT NULL REFERENCES feature_dataset_runs(dataset_id) ON DELETE CASCADE,
    training_version TEXT NOT NULL,
    model_version_id UUID REFERENCES model_versions(id),
    status TEXT NOT NULL
        CHECK (status IN ('running', 'insufficient_data', 'succeeded', 'failed')),
    train_fraction DOUBLE PRECISION NOT NULL CHECK (train_fraction > 0 AND train_fraction < 1),
    validation_fraction DOUBLE PRECISION NOT NULL
        CHECK (validation_fraction > 0 AND validation_fraction < 1),
    minimum_split_rows INTEGER NOT NULL CHECK (minimum_split_rows > 0),
    minimum_unique_stations INTEGER NOT NULL CHECK (minimum_unique_stations > 0),
    minimum_origin_span_hours INTEGER NOT NULL CHECK (minimum_origin_span_hours >= 0),
    artifact_directory TEXT,
    parameters JSONB NOT NULL,
    failure_details TEXT,
    started_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at TIMESTAMPTZ,
    CHECK (train_fraction + validation_fraction < 1),
    CHECK (completed_at IS NULL OR completed_at >= started_at),
    CHECK ((status = 'succeeded') = (model_version_id IS NOT NULL))
);

CREATE INDEX ix_xgboost_training_runs_dataset
    ON xgboost_training_runs (dataset_id, started_at DESC);

CREATE TABLE xgboost_horizon_results (
    training_run_id UUID NOT NULL
        REFERENCES xgboost_training_runs(training_run_id) ON DELETE CASCADE,
    horizon_minutes SMALLINT NOT NULL CHECK (horizon_minutes IN (30, 60, 90, 120, 180)),
    status TEXT NOT NULL
        CHECK (status IN ('insufficient_data', 'eligible_not_trained', 'trained')),
    insufficiency_reason TEXT,
    labeled_rows INTEGER NOT NULL CHECK (labeled_rows >= 0),
    train_rows INTEGER NOT NULL CHECK (train_rows >= 0),
    validation_rows INTEGER NOT NULL CHECK (validation_rows >= 0),
    test_rows INTEGER NOT NULL CHECK (test_rows >= 0),
    train_stations INTEGER NOT NULL CHECK (train_stations >= 0),
    validation_stations INTEGER NOT NULL CHECK (validation_stations >= 0),
    test_stations INTEGER NOT NULL CHECK (test_stations >= 0),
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
    baseline_evaluation_id UUID REFERENCES baseline_evaluation_runs(evaluation_id),
    baseline_status TEXT CHECK (baseline_status IN ('evaluated', 'insufficient_data', 'missing')),
    baseline_validation_bikes_mae DOUBLE PRECISION CHECK (baseline_validation_bikes_mae >= 0),
    baseline_validation_bikes_rmse DOUBLE PRECISION CHECK (baseline_validation_bikes_rmse >= 0),
    baseline_validation_docks_mae DOUBLE PRECISION CHECK (baseline_validation_docks_mae >= 0),
    baseline_validation_docks_rmse DOUBLE PRECISION CHECK (baseline_validation_docks_rmse >= 0),
    baseline_test_bikes_mae DOUBLE PRECISION CHECK (baseline_test_bikes_mae >= 0),
    baseline_test_bikes_rmse DOUBLE PRECISION CHECK (baseline_test_bikes_rmse >= 0),
    baseline_test_docks_mae DOUBLE PRECISION CHECK (baseline_test_docks_mae >= 0),
    baseline_test_docks_rmse DOUBLE PRECISION CHECK (baseline_test_docks_rmse >= 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (training_run_id, horizon_minutes),
    CHECK (
        (status = 'trained' AND insufficiency_reason IS NULL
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
        OR
        (status = 'eligible_not_trained' AND insufficiency_reason IS NULL
            AND validation_bikes_mae IS NULL AND validation_bikes_rmse IS NULL
            AND validation_docks_mae IS NULL AND validation_docks_rmse IS NULL
            AND test_bikes_mae IS NULL AND test_bikes_rmse IS NULL
            AND test_docks_mae IS NULL AND test_docks_rmse IS NULL)
    )
);

ALTER TABLE forecasts
    ADD COLUMN predicted_bikes_lower DOUBLE PRECISION,
    ADD COLUMN predicted_bikes_upper DOUBLE PRECISION,
    ADD COLUMN predicted_docks_lower DOUBLE PRECISION,
    ADD COLUMN predicted_docks_upper DOUBLE PRECISION,
    ADD COLUMN bike_shortage_risk DOUBLE PRECISION,
    ADD COLUMN dock_shortage_risk DOUBLE PRECISION,
    ADD COLUMN shortage_threshold SMALLINT,
    ADD CONSTRAINT ck_forecasts_bikes_interval CHECK (
        predicted_bikes_lower IS NULL OR predicted_bikes_upper IS NULL
        OR predicted_bikes_upper >= predicted_bikes_lower
    ),
    ADD CONSTRAINT ck_forecasts_docks_interval CHECK (
        predicted_docks_lower IS NULL OR predicted_docks_upper IS NULL
        OR predicted_docks_upper >= predicted_docks_lower
    ),
    ADD CONSTRAINT ck_forecasts_bike_risk CHECK (
        bike_shortage_risk IS NULL OR bike_shortage_risk BETWEEN 0 AND 1
    ),
    ADD CONSTRAINT ck_forecasts_dock_risk CHECK (
        dock_shortage_risk IS NULL OR dock_shortage_risk BETWEEN 0 AND 1
    ),
    ADD CONSTRAINT ck_forecasts_shortage_threshold CHECK (
        shortage_threshold IS NULL OR shortage_threshold >= 0
    );

CREATE VIEW app_station_xgboost_forecasts AS
WITH ranked AS (
    SELECT
        f.*,
        row_number() OVER (
            PARTITION BY f.station_id, f.horizon_minutes
            ORDER BY f.generated_at DESC, f.id DESC
        ) AS recency_rank
    FROM forecasts f
    JOIN model_versions m ON m.id = f.model_version_id
    WHERE m.algorithm = 'xgboost'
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
    r.predicted_bikes_lower,
    r.predicted_bikes_upper,
    r.predicted_docks_lower,
    r.predicted_docks_upper,
    r.bike_shortage_risk,
    r.dock_shortage_risk,
    r.shortage_threshold,
    m.id AS model_version_id,
    m.version AS model_version,
    a.source_reported_at AS source_observed_at,
    extract(epoch FROM r.generated_at - a.source_reported_at)::integer AS source_age_seconds,
    a.is_installed,
    a.is_renting,
    a.is_returning
FROM ranked r
JOIN model_versions m ON m.id = r.model_version_id
JOIN stations s ON s.station_id = r.station_id
JOIN station_availability a ON a.id = r.source_observation_id
WHERE r.recency_rank = 1;

COMMENT ON TABLE xgboost_training_runs IS
'Reproducible all-horizon XGBoost training attempts. Insufficient genuine coverage is a terminal, model-free result.';
COMMENT ON TABLE xgboost_horizon_results IS
'Chronological coverage, XGBoost holdout metrics, and same-dataset persistence baseline comparisons by horizon. Eligible horizons remain explicitly untrained when any other requested horizon fails the all-horizon gate.';
COMMENT ON VIEW app_station_xgboost_forecasts IS
'Latest bounded XGBoost forecasts with model lineage, residual-based shortage-risk estimates, and source freshness.';
