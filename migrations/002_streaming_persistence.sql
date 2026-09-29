-- Kafka v1 lacks station metadata and the raw GBFS document. Unknown is NULL,
-- never invented coordinates, names, or raw snapshots. Existing values survive.
ALTER TABLE stations ALTER COLUMN name DROP NOT NULL;
ALTER TABLE stations ALTER COLUMN latitude DROP NOT NULL;
ALTER TABLE stations ALTER COLUMN longitude DROP NOT NULL;
ALTER TABLE stations ALTER COLUMN metadata_updated_at DROP NOT NULL;
ALTER TABLE station_availability ALTER COLUMN availability_snapshot_id DROP NOT NULL;
ALTER TABLE station_availability ADD COLUMN event_id UUID UNIQUE;

CREATE TABLE streaming_event_receipts (
    event_id UUID PRIMARY KEY,
    observation_id BIGINT NOT NULL REFERENCES station_availability(id),
    kafka_topic TEXT NOT NULL,
    kafka_partition INTEGER NOT NULL,
    kafka_offset BIGINT NOT NULL,
    raw_event JSONB NOT NULL,
    persisted_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (kafka_topic, kafka_partition, kafka_offset)
);
