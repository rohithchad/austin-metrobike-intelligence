-- Cover the latest-event and time-pattern scans without changing source facts.
CREATE INDEX ix_station_availability_analytics_cover
    ON station_availability (station_id, source_reported_at DESC)
    INCLUDE (
        source_status_updated_at, ingested_at, bikes_available, bikes_disabled,
        docks_available, docks_disabled, is_installed, is_renting, is_returning
    );
CREATE INDEX ix_historical_trips_end_station
    ON historical_trips (end_station_id, ended_at DESC)
    WHERE end_station_id IS NOT NULL;

CREATE VIEW analytics_station_inventory_history AS
WITH sequenced AS (
    SELECT
        a.*,
        lag(a.bikes_available) OVER station_time AS previous_bikes_available,
        lag(a.is_installed) OVER station_time AS previous_is_installed,
        lag(a.is_renting) OVER station_time AS previous_is_renting,
        lag(a.is_returning) OVER station_time AS previous_is_returning,
        lead(a.source_reported_at) OVER station_time AS next_observed_at
    FROM station_availability a
    WINDOW station_time AS (PARTITION BY a.station_id ORDER BY a.source_reported_at)
)
SELECT
    q.id AS observation_id,
    q.station_id,
    s.name AS station_name,
    'observed_inventory'::text AS measure_type,
    q.source_reported_at AS observed_at,
    q.source_reported_at AT TIME ZONE 'America/Chicago' AS observed_at_austin,
    q.source_status_updated_at,
    q.ingested_at,
    q.bikes_available,
    q.bikes_disabled,
    q.docks_available,
    q.docks_disabled,
    q.is_installed,
    q.is_renting,
    q.is_returning,
    s.capacity,
    CASE
        WHEN q.bikes_available + q.docks_available = 0 THEN NULL
        ELSE q.bikes_available::numeric / (q.bikes_available + q.docks_available)
    END AS usable_fill_ratio,
    q.bikes_available - q.previous_bikes_available AS bikes_change_since_previous,
    q.next_observed_at,
    extract(epoch FROM q.next_observed_at - q.source_reported_at)::bigint
        AS seconds_until_next_observation,
    CASE
        WHEN q.next_observed_at IS NULL THEN 'latest_observation'
        WHEN q.next_observed_at - q.source_reported_at <= interval '90 seconds'
            THEN 'near_contiguous_change_events'
        ELSE 'unobserved_or_unchanged'
    END AS interval_coverage,
    CASE
        WHEN NOT q.is_installed THEN 'not_installed'
        WHEN NOT q.is_renting AND NOT q.is_returning THEN 'closed'
        WHEN NOT q.is_renting THEN 'returns_only'
        WHEN NOT q.is_returning THEN 'rentals_only'
        ELSE 'operational'
    END AS operational_state,
    CASE
        WHEN q.bikes_available = 0 THEN 'empty'
        WHEN q.docks_available = 0 THEN 'full'
        ELSE 'available'
    END AS inventory_state,
    q.previous_is_installed IS NOT NULL AND (
        q.is_installed IS DISTINCT FROM q.previous_is_installed
        OR q.is_renting IS DISTINCT FROM q.previous_is_renting
        OR q.is_returning IS DISTINCT FROM q.previous_is_returning
    ) AS status_changed,
    q.availability_snapshot_id IS NOT NULL AS linked_to_raw_snapshot,
    q.event_id
FROM sequenced q
JOIN stations s ON s.station_id = q.station_id;

COMMENT ON VIEW analytics_station_inventory_history IS
'Observed GBFS inventory change records only. Gaps are not forward-filled because unchanged and uncollected periods cannot be distinguished.';

CREATE VIEW analytics_current_station_availability AS
WITH latest AS (
    SELECT DISTINCT ON (h.station_id) h.*
    FROM analytics_station_inventory_history h
    ORDER BY h.station_id, h.observed_at DESC, h.observation_id DESC
)
SELECT
    latest.*,
    greatest(0, extract(epoch FROM now() - latest.source_status_updated_at))::bigint
        AS source_age_seconds,
    greatest(0, extract(epoch FROM latest.ingested_at - latest.source_status_updated_at))::bigint
        AS ingestion_lag_seconds,
    CASE
        WHEN now() - latest.source_status_updated_at <= interval '90 seconds' THEN 'fresh'
        WHEN now() - latest.source_status_updated_at <= interval '10 minutes' THEN 'delayed'
        ELSE 'stale'
    END AS freshness_status
FROM latest;

COMMENT ON VIEW analytics_current_station_availability IS
'Latest observed inventory per station, not a claim that stale values remain current. Fresh is within 3x the verified 30-second source TTL.';

CREATE VIEW analytics_station_hourly_patterns AS
SELECT
    station_id,
    max(station_name) AS station_name,
    extract(isodow FROM observed_at_austin)::smallint AS austin_iso_weekday,
    extract(hour FROM observed_at_austin)::smallint AS austin_hour,
    'observed_inventory'::text AS measure_type,
    count(*) AS observation_count,
    count(DISTINCT observed_at_austin::date) AS observed_local_days,
    min(observed_at) AS first_observed_at,
    max(observed_at) AS last_observed_at,
    avg(bikes_available)::numeric(12, 3) AS avg_bikes_available,
    avg(docks_available)::numeric(12, 3) AS avg_docks_available,
    avg(usable_fill_ratio)::numeric(12, 6) AS avg_usable_fill_ratio,
    count(*) FILTER (WHERE inventory_state = 'empty') AS empty_observation_count,
    count(*) FILTER (WHERE inventory_state = 'full') AS full_observation_count,
    count(*) FILTER (WHERE operational_state IN ('closed', 'not_installed'))
        AS unavailable_observation_count,
    count(*) FILTER (WHERE interval_coverage = 'unobserved_or_unchanged') AS uncertain_gap_count,
    (count(*) FILTER (WHERE inventory_state = 'empty'))::numeric / count(*)
        AS empty_observation_rate,
    (count(*) FILTER (WHERE inventory_state = 'full'))::numeric / count(*)
        AS full_observation_rate
FROM analytics_station_inventory_history
GROUP BY station_id, extract(isodow FROM observed_at_austin), extract(hour FROM observed_at_austin);

COMMENT ON VIEW analytics_station_hourly_patterns IS
'Austin-local observed-event patterns. Rates use stored observations as denominator and are not time-weighted availability estimates.';

CREATE VIEW analytics_station_constraint_patterns AS
SELECT
    station_id, station_name, austin_iso_weekday, austin_hour, measure_type,
    'empty'::text AS constraint_type,
    empty_observation_count AS constrained_observation_count,
    observation_count,
    empty_observation_rate AS constrained_observation_rate,
    dense_rank() OVER (
        PARTITION BY station_id
        ORDER BY empty_observation_rate DESC, empty_observation_count DESC,
                 austin_iso_weekday, austin_hour
    ) AS station_constraint_rank
FROM analytics_station_hourly_patterns
WHERE empty_observation_count > 0
UNION ALL
SELECT
    station_id, station_name, austin_iso_weekday, austin_hour, measure_type,
    'full'::text,
    full_observation_count,
    observation_count,
    full_observation_rate,
    dense_rank() OVER (
        PARTITION BY station_id
        ORDER BY full_observation_rate DESC, full_observation_count DESC,
                 austin_iso_weekday, austin_hour
    )
FROM analytics_station_hourly_patterns
WHERE full_observation_count > 0;

COMMENT ON VIEW analytics_station_constraint_patterns IS
'Ranked empty/full observation buckets, not measured outage durations; consult observation_count before interpreting rates.';

CREATE VIEW analytics_station_status_changes AS
SELECT
    observation_id, station_id, station_name, observed_at, observed_at_austin,
    previous_is_installed, is_installed,
    previous_is_renting, is_renting,
    previous_is_returning, is_returning
FROM (
    SELECT
        h.*,
        lag(h.is_installed) OVER station_time AS previous_is_installed,
        lag(h.is_renting) OVER station_time AS previous_is_renting,
        lag(h.is_returning) OVER station_time AS previous_is_returning
    FROM analytics_station_inventory_history h
    WINDOW station_time AS (PARTITION BY h.station_id ORDER BY h.observed_at, h.observation_id)
) changes
WHERE previous_is_installed IS NOT NULL
  AND (
      is_installed IS DISTINCT FROM previous_is_installed
      OR is_renting IS DISTINCT FROM previous_is_renting
      OR is_returning IS DISTINCT FROM previous_is_returning
  );

COMMENT ON VIEW analytics_station_status_changes IS
'Observed changes in GBFS operational flags; no status is inferred inside observation gaps.';

CREATE VIEW analytics_trip_kiosk_hourly_trends AS
WITH endpoint_events AS (
    SELECT
        source_trip_id, 'checkout'::text AS endpoint_role,
        checkout_kiosk_id AS source_kiosk_id, checkout_kiosk_name AS source_kiosk_name,
        start_station_id AS matched_station_id, start_station_match AS match_method,
        started_at AS event_at, duration_seconds, bicycle_id
    FROM historical_trips
    UNION ALL
    SELECT
        source_trip_id, 'return'::text,
        return_kiosk_id, return_kiosk_name,
        end_station_id, end_station_match,
        ended_at, duration_seconds, bicycle_id
    FROM historical_trips
)
SELECT
    source_kiosk_id,
    source_kiosk_name,
    matched_station_id,
    match_method,
    date_trunc('hour', event_at AT TIME ZONE 'America/Chicago') AS austin_local_hour,
    'derived_trip_activity'::text AS measure_type,
    count(*) FILTER (WHERE endpoint_role = 'checkout') AS checkout_count,
    count(*) FILTER (WHERE endpoint_role = 'return') AS return_count,
    count(DISTINCT source_trip_id) AS distinct_trip_count,
    count(DISTINCT bicycle_id) AS distinct_bicycle_count,
    avg(duration_seconds)::numeric(14, 3) AS avg_trip_duration_seconds
FROM endpoint_events
GROUP BY source_kiosk_id, source_kiosk_name, matched_station_id, match_method,
         date_trunc('hour', event_at AT TIME ZONE 'America/Chicago');

COMMENT ON VIEW analytics_trip_kiosk_hourly_trends IS
'Trip-derived checkout/return activity for original kiosk identities, including unmatched kiosks. It contains no inventory observations.';

CREATE VIEW analytics_station_utilization_indicators AS
WITH events AS (
    SELECT source_trip_id, start_station_id AS station_id, 'checkout'::text AS endpoint_role,
           started_at AS event_at, duration_seconds, bicycle_id
    FROM historical_trips WHERE start_station_id IS NOT NULL
    UNION ALL
    SELECT source_trip_id, end_station_id, 'return', ended_at, duration_seconds, bicycle_id
    FROM historical_trips WHERE end_station_id IS NOT NULL
)
SELECT
    e.station_id,
    s.name AS station_name,
    'derived_trip_activity'::text AS measure_type,
    min(e.event_at) AS first_trip_event_at,
    max(e.event_at) AS last_trip_event_at,
    count(*) FILTER (WHERE e.endpoint_role = 'checkout') AS matched_checkout_count,
    count(*) FILTER (WHERE e.endpoint_role = 'return') AS matched_return_count,
    count(DISTINCT e.source_trip_id) AS matched_distinct_trip_count,
    count(DISTINCT e.bicycle_id) AS distinct_bicycle_count,
    count(DISTINCT (e.event_at AT TIME ZONE 'America/Chicago')::date) AS active_local_days,
    (count(*) FILTER (WHERE e.endpoint_role = 'return')
     - count(*) FILTER (WHERE e.endpoint_role = 'checkout')) AS matched_net_bike_flow,
    (avg(e.duration_seconds) FILTER (WHERE e.endpoint_role = 'checkout'))::numeric(14, 3)
        AS avg_departing_trip_duration_seconds
FROM events e
JOIN stations s ON s.station_id = e.station_id
GROUP BY e.station_id, s.name;

COMMENT ON VIEW analytics_station_utilization_indicators IS
'Utilization indicators derived only from conservatively matched historical trip endpoints. They are activity counts, never inventory or occupancy labels.';
