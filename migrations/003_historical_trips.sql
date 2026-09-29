ALTER TABLE historical_trips
    ALTER COLUMN source_trip_id SET NOT NULL,
    ADD COLUMN source_dataset_id TEXT NOT NULL DEFAULT 'tyfh-5r8s',
    ADD COLUMN source_dataset_updated_at TIMESTAMPTZ,
    ADD COLUMN membership_type TEXT,
    ADD COLUMN bicycle_id TEXT,
    ADD COLUMN bike_type TEXT,
    ADD COLUMN checkout_kiosk_id TEXT,
    ADD COLUMN checkout_kiosk_name TEXT,
    ADD COLUMN return_kiosk_id TEXT,
    ADD COLUMN return_kiosk_name TEXT,
    ADD COLUMN start_station_match TEXT NOT NULL DEFAULT 'unmatched'
        CHECK (start_station_match IN ('id_exact', 'name_exact', 'unmatched')),
    ADD COLUMN end_station_match TEXT NOT NULL DEFAULT 'unmatched'
        CHECK (end_station_match IN ('id_exact', 'name_exact', 'unmatched'));

CREATE INDEX ix_historical_trips_checkout_source
    ON historical_trips (checkout_kiosk_id, started_at DESC);
CREATE INDEX ix_historical_trips_return_source
    ON historical_trips (return_kiosk_id, ended_at DESC);

CREATE TABLE historical_trip_ingestion_state (
    source_dataset_id TEXT PRIMARY KEY,
    last_trip_id BIGINT NOT NULL DEFAULT 0 CHECK (last_trip_id >= 0),
    source_rows_updated_at TIMESTAMPTZ,
    last_success_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    records_accepted BIGINT NOT NULL DEFAULT 0 CHECK (records_accepted >= 0),
    records_rejected BIGINT NOT NULL DEFAULT 0 CHECK (records_rejected >= 0)
);

CREATE TABLE historical_trip_rejections (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source_dataset_id TEXT NOT NULL,
    source_trip_id TEXT,
    source_payload_hash TEXT NOT NULL,
    error_codes TEXT[] NOT NULL,
    error_details TEXT NOT NULL,
    raw_trip JSONB NOT NULL,
    source_dataset_updated_at TIMESTAMPTZ,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (source_dataset_id, source_payload_hash)
);

CREATE INDEX ix_historical_trip_rejections_trip
    ON historical_trip_rejections (source_trip_id);
