# ruff: noqa: E501
"""Build a reproducible, leakage-controlled multi-horizon forecasting feature dataset."""

from __future__ import annotations

import argparse
import json
from dataclasses import dataclass
from datetime import UTC, datetime
from uuid import NAMESPACE_URL, UUID, uuid5

from psycopg.types.json import Jsonb

from metrobike_intelligence.storage.postgres import connect, run_migrations

DATASET_VERSION = "station-inventory-v1"
HORIZONS = (30, 60, 90, 120, 180)


@dataclass(frozen=True)
class FeatureBuildResult:
    dataset_id: UUID
    as_of: datetime
    source_observations: int
    feature_rows: int
    label_coverage: dict[str, dict[str, int]]


def dataset_identity(as_of: datetime, tolerance_seconds: int, source_max: datetime | None) -> UUID:
    identity = (
        f"austin-metrobike:{DATASET_VERSION}:{as_of.isoformat()}:"
        f"{tolerance_seconds}:{source_max.isoformat() if source_max else 'empty'}"
    )
    return uuid5(NAMESPACE_URL, identity)


def build_feature_dataset(
    connection, *, as_of: datetime, label_tolerance_seconds: int = 600
) -> FeatureBuildResult:
    """Atomically rebuild one deterministic dataset from facts available by ``as_of``."""
    if as_of.tzinfo is None:
        raise ValueError("as_of must include a timezone")
    if label_tolerance_seconds < 0 or label_tolerance_seconds > 1800:
        raise ValueError("label_tolerance_seconds must be between 0 and 1800")
    as_of = as_of.astimezone(UTC)
    source_count, source_max = connection.execute(
        """
        SELECT count(*), max(source_reported_at)
        FROM station_availability
        WHERE source_reported_at <= %s AND ingested_at <= %s
        """,
        (as_of, as_of),
    ).fetchone()
    dataset_id = dataset_identity(as_of, label_tolerance_seconds, source_max)
    with connection.transaction():
        connection.execute(
            """
            INSERT INTO feature_dataset_runs (
                dataset_id,dataset_version,as_of,label_tolerance_seconds,
                source_observation_count,source_max_observed_at,status
            ) VALUES (%s,%s,%s,%s,%s,%s,'running')
            ON CONFLICT (dataset_id) DO UPDATE SET
                status='running',completed_at=NULL,created_at=now(),
                source_observation_count=EXCLUDED.source_observation_count
            """,
            (
                dataset_id,
                DATASET_VERSION,
                as_of,
                label_tolerance_seconds,
                source_count,
                source_max,
            ),
        )
        connection.execute(
            "DELETE FROM station_forecast_features WHERE dataset_id=%s", (dataset_id,)
        )
        connection.execute(FEATURE_INSERT_SQL, (as_of, label_tolerance_seconds, dataset_id))
        feature_rows = connection.execute(
            "SELECT count(*) FROM station_forecast_features WHERE dataset_id=%s", (dataset_id,)
        ).fetchone()[0]
        coverage = _coverage(connection, dataset_id)
        connection.execute(
            """
            UPDATE feature_dataset_runs
            SET status='succeeded',feature_row_count=%s,label_coverage=%s,completed_at=now()
            WHERE dataset_id=%s
            """,
            (feature_rows, Jsonb(coverage), dataset_id),
        )
    return FeatureBuildResult(dataset_id, as_of, int(source_count), int(feature_rows), coverage)


def _coverage(connection, dataset_id: UUID) -> dict[str, dict[str, int]]:
    result: dict[str, dict[str, int]] = {}
    for horizon in HORIZONS:
        available, trainable = connection.execute(
            f"""
            SELECT count(*) FILTER (WHERE label_observed_at_{horizon}m IS NOT NULL),
                   count(*) FILTER (WHERE label_trainable_{horizon}m)
            FROM station_forecast_features WHERE dataset_id=%s
            """,  # noqa: S608 - horizon is a module constant, never user input.
            (dataset_id,),
        ).fetchone()
        result[str(horizon)] = {"available": int(available), "trainable": int(trainable)}
    return result


def parse_timestamp(value: str) -> datetime:
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise ValueError("--as-of must include a timezone")
    return parsed


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--as-of", help="ISO-8601 cutoff; defaults to the current UTC instant")
    parser.add_argument("--label-tolerance-seconds", type=int, default=600)
    parser.add_argument("--database-url")
    args = parser.parse_args()
    as_of = parse_timestamp(args.as_of) if args.as_of else datetime.now(UTC)
    with connect(args.database_url) as connection:
        run_migrations(connection)
        result = build_feature_dataset(
            connection,
            as_of=as_of,
            label_tolerance_seconds=args.label_tolerance_seconds,
        )
    print(
        json.dumps(
            {
                "dataset_id": str(result.dataset_id),
                "as_of": result.as_of.isoformat(),
                "source_observations": result.source_observations,
                "feature_rows": result.feature_rows,
                "label_coverage": result.label_coverage,
            },
            sort_keys=True,
        )
    )


FEATURE_INSERT_SQL = """
WITH parameters AS (
    SELECT %s::timestamptz AS as_of, %s::integer AS tolerance_seconds
), available AS (
    SELECT a.*
    FROM station_availability a, parameters p
    WHERE a.source_reported_at <= p.as_of AND a.ingested_at <= p.as_of
), windowed AS (
    SELECT
        a.*,
        a.bikes_available + a.bikes_disabled + a.docks_available + a.docks_disabled
            AS observed_capacity,
        history.previous_observed_at,
        history.lag_1_bikes,history.lag_1_docks,
        history.lag_2_bikes,history.lag_2_docks,
        history.lag_3_bikes,history.lag_3_docks,
        history.previous_capacity,
        history.observations_30m,history.avg_bikes_30m,history.avg_docks_30m,
        history.observations_60m,history.avg_bikes_60m,history.avg_docks_60m,
        history.observations_180m,history.avg_bikes_180m,history.avg_docks_180m,
        history.min_bikes_180m,history.max_bikes_180m
    FROM available a
    LEFT JOIN LATERAL (
        SELECT
            (array_agg(h.source_reported_at ORDER BY h.source_reported_at DESC)
                FILTER (WHERE h.source_reported_at < a.source_reported_at))[1]
                AS previous_observed_at,
            (array_agg(h.bikes_available ORDER BY h.source_reported_at DESC)
                FILTER (WHERE h.source_reported_at < a.source_reported_at))[1] AS lag_1_bikes,
            (array_agg(h.docks_available ORDER BY h.source_reported_at DESC)
                FILTER (WHERE h.source_reported_at < a.source_reported_at))[1] AS lag_1_docks,
            (array_agg(h.bikes_available ORDER BY h.source_reported_at DESC)
                FILTER (WHERE h.source_reported_at < a.source_reported_at))[2] AS lag_2_bikes,
            (array_agg(h.docks_available ORDER BY h.source_reported_at DESC)
                FILTER (WHERE h.source_reported_at < a.source_reported_at))[2] AS lag_2_docks,
            (array_agg(h.bikes_available ORDER BY h.source_reported_at DESC)
                FILTER (WHERE h.source_reported_at < a.source_reported_at))[3] AS lag_3_bikes,
            (array_agg(h.docks_available ORDER BY h.source_reported_at DESC)
                FILTER (WHERE h.source_reported_at < a.source_reported_at))[3] AS lag_3_docks,
            (array_agg(h.bikes_available+h.bikes_disabled+h.docks_available+h.docks_disabled
                       ORDER BY h.source_reported_at DESC)
                FILTER (WHERE h.source_reported_at < a.source_reported_at))[1]
                AS previous_capacity,
            count(*) FILTER (WHERE h.source_reported_at >= a.source_reported_at-interval '30 min')::integer AS observations_30m,
            avg(h.bikes_available) FILTER (WHERE h.source_reported_at >= a.source_reported_at-interval '30 min') AS avg_bikes_30m,
            avg(h.docks_available) FILTER (WHERE h.source_reported_at >= a.source_reported_at-interval '30 min') AS avg_docks_30m,
            count(*) FILTER (WHERE h.source_reported_at >= a.source_reported_at-interval '60 min')::integer AS observations_60m,
            avg(h.bikes_available) FILTER (WHERE h.source_reported_at >= a.source_reported_at-interval '60 min') AS avg_bikes_60m,
            avg(h.docks_available) FILTER (WHERE h.source_reported_at >= a.source_reported_at-interval '60 min') AS avg_docks_60m,
            count(*) FILTER (WHERE h.source_reported_at >= a.source_reported_at-interval '180 min')::integer AS observations_180m,
            avg(h.bikes_available) FILTER (WHERE h.source_reported_at >= a.source_reported_at-interval '180 min') AS avg_bikes_180m,
            avg(h.docks_available) FILTER (WHERE h.source_reported_at >= a.source_reported_at-interval '180 min') AS avg_docks_180m,
            min(h.bikes_available) FILTER (WHERE h.source_reported_at >= a.source_reported_at-interval '180 min') AS min_bikes_180m,
            max(h.bikes_available) FILTER (WHERE h.source_reported_at >= a.source_reported_at-interval '180 min') AS max_bikes_180m
        FROM available h
        WHERE h.station_id=a.station_id
          AND h.source_reported_at <= a.source_reported_at
          AND h.ingested_at <= a.ingested_at
    ) history ON true
), base AS (
    SELECT
        w.*,
        extract(epoch FROM w.source_reported_at - w.previous_observed_at)::integer
            AS seconds_since_previous,
        CASE WHEN w.source_reported_at > w.previous_observed_at THEN
            (w.bikes_available - w.lag_1_bikes) * 3600.0
                / extract(epoch FROM w.source_reported_at - w.previous_observed_at)
        END AS bikes_change_per_hour,
        CASE WHEN w.source_reported_at > w.previous_observed_at THEN
            (w.docks_available - w.lag_1_docks) * 3600.0
                / extract(epoch FROM w.source_reported_at - w.previous_observed_at)
        END AS docks_change_per_hour
    FROM windowed w
)
INSERT INTO station_forecast_features (
    dataset_id,source_observation_id,station_id,feature_at,forecast_created_at,feature_at_austin,
    austin_iso_weekday,austin_hour,observed_capacity,current_bikes_available,
    current_docks_available,current_bikes_disabled,current_docks_disabled,
    is_installed,is_renting,is_returning,origin_is_operational,
    previous_observed_at,seconds_since_previous,previous_observed_capacity,
    capacity_changed_since_previous,lag_1_bikes_available,lag_1_docks_available,
    lag_2_bikes_available,lag_2_docks_available,lag_3_bikes_available,lag_3_docks_available,
    bikes_change_per_hour,docks_change_per_hour,
    observations_30m,avg_bikes_30m,avg_docks_30m,
    observations_60m,avg_bikes_60m,avg_docks_60m,
    observations_180m,avg_bikes_180m,avg_docks_180m,min_bikes_180m,max_bikes_180m,
    prior_trip_departures_same_dow_hour,prior_trip_arrivals_same_dow_hour,
    prior_trip_avg_duration_seconds,
    label_bikes_30m,label_docks_30m,label_capacity_30m,label_observed_at_30m,
    label_timing_error_seconds_30m,label_operational_30m,label_capacity_changed_30m,
    label_had_closure_30m,label_trainable_30m,
    label_bikes_60m,label_docks_60m,label_capacity_60m,label_observed_at_60m,
    label_timing_error_seconds_60m,label_operational_60m,label_capacity_changed_60m,
    label_had_closure_60m,label_trainable_60m,
    label_bikes_90m,label_docks_90m,label_capacity_90m,label_observed_at_90m,
    label_timing_error_seconds_90m,label_operational_90m,label_capacity_changed_90m,
    label_had_closure_90m,label_trainable_90m,
    label_bikes_120m,label_docks_120m,label_capacity_120m,label_observed_at_120m,
    label_timing_error_seconds_120m,label_operational_120m,label_capacity_changed_120m,
    label_had_closure_120m,label_trainable_120m,
    label_bikes_180m,label_docks_180m,label_capacity_180m,label_observed_at_180m,
    label_timing_error_seconds_180m,label_operational_180m,label_capacity_changed_180m,
    label_had_closure_180m,label_trainable_180m
)
SELECT
    %s::uuid,b.id,b.station_id,b.source_reported_at,b.ingested_at,
    b.source_reported_at AT TIME ZONE 'America/Chicago',
    extract(isodow FROM b.source_reported_at AT TIME ZONE 'America/Chicago')::smallint,
    extract(hour FROM b.source_reported_at AT TIME ZONE 'America/Chicago')::smallint,
    b.observed_capacity,b.bikes_available,b.docks_available,b.bikes_disabled,b.docks_disabled,
    b.is_installed,b.is_renting,b.is_returning,
    b.is_installed AND b.is_renting AND b.is_returning,
    b.previous_observed_at,b.seconds_since_previous,b.previous_capacity,
    b.previous_capacity IS NOT NULL AND b.previous_capacity <> b.observed_capacity,
    b.lag_1_bikes,b.lag_1_docks,b.lag_2_bikes,b.lag_2_docks,b.lag_3_bikes,b.lag_3_docks,
    b.bikes_change_per_hour,b.docks_change_per_hour,
    b.observations_30m,b.avg_bikes_30m,b.avg_docks_30m,
    b.observations_60m,b.avg_bikes_60m,b.avg_docks_60m,
    b.observations_180m,b.avg_bikes_180m,b.avg_docks_180m,
    b.min_bikes_180m,b.max_bikes_180m,
    trips.departures,trips.arrivals,trips.avg_departure_duration,
    l30.bikes,l30.docks,l30.capacity,l30.observed_at,l30.timing_error,
    l30.operational,l30.capacity_changed,l30.had_closure,
    coalesce(b.is_installed AND b.is_renting AND b.is_returning AND l30.operational
             AND NOT l30.capacity_changed AND NOT l30.had_closure,false),
    l60.bikes,l60.docks,l60.capacity,l60.observed_at,l60.timing_error,
    l60.operational,l60.capacity_changed,l60.had_closure,
    coalesce(b.is_installed AND b.is_renting AND b.is_returning AND l60.operational
             AND NOT l60.capacity_changed AND NOT l60.had_closure,false),
    l90.bikes,l90.docks,l90.capacity,l90.observed_at,l90.timing_error,
    l90.operational,l90.capacity_changed,l90.had_closure,
    coalesce(b.is_installed AND b.is_renting AND b.is_returning AND l90.operational
             AND NOT l90.capacity_changed AND NOT l90.had_closure,false),
    l120.bikes,l120.docks,l120.capacity,l120.observed_at,l120.timing_error,
    l120.operational,l120.capacity_changed,l120.had_closure,
    coalesce(b.is_installed AND b.is_renting AND b.is_returning AND l120.operational
             AND NOT l120.capacity_changed AND NOT l120.had_closure,false),
    l180.bikes,l180.docks,l180.capacity,l180.observed_at,l180.timing_error,
    l180.operational,l180.capacity_changed,l180.had_closure,
    coalesce(b.is_installed AND b.is_renting AND b.is_returning AND l180.operational
             AND NOT l180.capacity_changed AND NOT l180.had_closure,false)
FROM base b
CROSS JOIN parameters p
LEFT JOIN LATERAL (
    SELECT
        count(*) FILTER (WHERE role='departure')::bigint AS departures,
        count(*) FILTER (WHERE role='arrival')::bigint AS arrivals,
        avg(duration_seconds) FILTER (WHERE role='departure')::double precision
            AS avg_departure_duration
    FROM (
        SELECT 'departure'::text role,started_at event_at,duration_seconds
        FROM historical_trips
        WHERE start_station_id=b.station_id AND started_at < b.source_reported_at
          AND ingested_at <= b.ingested_at
        UNION ALL
        SELECT 'arrival',ended_at,duration_seconds
        FROM historical_trips
        WHERE end_station_id=b.station_id AND ended_at < b.source_reported_at
          AND ingested_at <= b.ingested_at
    ) e
    WHERE extract(isodow FROM e.event_at AT TIME ZONE 'America/Chicago') =
          extract(isodow FROM b.source_reported_at AT TIME ZONE 'America/Chicago')
      AND extract(hour FROM e.event_at AT TIME ZONE 'America/Chicago') =
          extract(hour FROM b.source_reported_at AT TIME ZONE 'America/Chicago')
) trips ON true
LEFT JOIN LATERAL (
    SELECT f.bikes_available bikes,f.docks_available docks,
           f.bikes_available+f.bikes_disabled+f.docks_available+f.docks_disabled capacity,
           f.source_reported_at observed_at,
           abs(extract(epoch FROM (f.source_reported_at-(b.source_reported_at+interval '30 min'))))::integer timing_error,
           f.is_installed AND f.is_renting AND f.is_returning operational,
           EXISTS (SELECT 1 FROM station_availability x WHERE x.station_id=b.station_id
                   AND x.source_reported_at>b.source_reported_at AND x.source_reported_at<=f.source_reported_at AND x.ingested_at<=p.as_of
                   AND x.bikes_available+x.bikes_disabled+x.docks_available+x.docks_disabled<>b.observed_capacity) capacity_changed,
           EXISTS (SELECT 1 FROM station_availability x WHERE x.station_id=b.station_id
                   AND x.source_reported_at>b.source_reported_at AND x.source_reported_at<=f.source_reported_at AND x.ingested_at<=p.as_of
                   AND NOT (x.is_installed AND x.is_renting AND x.is_returning)) had_closure
    FROM station_availability f
    WHERE f.station_id=b.station_id AND f.source_reported_at>b.source_reported_at
      AND f.source_reported_at<=p.as_of AND f.ingested_at<=p.as_of
      AND f.source_reported_at BETWEEN b.source_reported_at+interval '30 min'-make_interval(secs=>p.tolerance_seconds)
                                   AND b.source_reported_at+interval '30 min'+make_interval(secs=>p.tolerance_seconds)
    ORDER BY abs(extract(epoch FROM (f.source_reported_at-(b.source_reported_at+interval '30 min')))),f.source_reported_at
    LIMIT 1
) l30 ON true
LEFT JOIN LATERAL (
    SELECT f.bikes_available bikes,f.docks_available docks,
           f.bikes_available+f.bikes_disabled+f.docks_available+f.docks_disabled capacity,
           f.source_reported_at observed_at,
           abs(extract(epoch FROM (f.source_reported_at-(b.source_reported_at+interval '60 min'))))::integer timing_error,
           f.is_installed AND f.is_renting AND f.is_returning operational,
           EXISTS (SELECT 1 FROM station_availability x WHERE x.station_id=b.station_id AND x.source_reported_at>b.source_reported_at AND x.source_reported_at<=f.source_reported_at AND x.ingested_at<=p.as_of AND x.bikes_available+x.bikes_disabled+x.docks_available+x.docks_disabled<>b.observed_capacity) capacity_changed,
           EXISTS (SELECT 1 FROM station_availability x WHERE x.station_id=b.station_id AND x.source_reported_at>b.source_reported_at AND x.source_reported_at<=f.source_reported_at AND x.ingested_at<=p.as_of AND NOT (x.is_installed AND x.is_renting AND x.is_returning)) had_closure
    FROM station_availability f
    WHERE f.station_id=b.station_id AND f.source_reported_at>b.source_reported_at AND f.source_reported_at<=p.as_of AND f.ingested_at<=p.as_of
      AND f.source_reported_at BETWEEN b.source_reported_at+interval '60 min'-make_interval(secs=>p.tolerance_seconds) AND b.source_reported_at+interval '60 min'+make_interval(secs=>p.tolerance_seconds)
    ORDER BY abs(extract(epoch FROM (f.source_reported_at-(b.source_reported_at+interval '60 min')))),f.source_reported_at LIMIT 1
) l60 ON true
LEFT JOIN LATERAL (
    SELECT f.bikes_available bikes,f.docks_available docks,f.bikes_available+f.bikes_disabled+f.docks_available+f.docks_disabled capacity,f.source_reported_at observed_at,
           abs(extract(epoch FROM (f.source_reported_at-(b.source_reported_at+interval '90 min'))))::integer timing_error,
           f.is_installed AND f.is_renting AND f.is_returning operational,
           EXISTS (SELECT 1 FROM station_availability x WHERE x.station_id=b.station_id AND x.source_reported_at>b.source_reported_at AND x.source_reported_at<=f.source_reported_at AND x.ingested_at<=p.as_of AND x.bikes_available+x.bikes_disabled+x.docks_available+x.docks_disabled<>b.observed_capacity) capacity_changed,
           EXISTS (SELECT 1 FROM station_availability x WHERE x.station_id=b.station_id AND x.source_reported_at>b.source_reported_at AND x.source_reported_at<=f.source_reported_at AND x.ingested_at<=p.as_of AND NOT (x.is_installed AND x.is_renting AND x.is_returning)) had_closure
    FROM station_availability f
    WHERE f.station_id=b.station_id AND f.source_reported_at>b.source_reported_at AND f.source_reported_at<=p.as_of AND f.ingested_at<=p.as_of
      AND f.source_reported_at BETWEEN b.source_reported_at+interval '90 min'-make_interval(secs=>p.tolerance_seconds) AND b.source_reported_at+interval '90 min'+make_interval(secs=>p.tolerance_seconds)
    ORDER BY abs(extract(epoch FROM (f.source_reported_at-(b.source_reported_at+interval '90 min')))),f.source_reported_at LIMIT 1
) l90 ON true
LEFT JOIN LATERAL (
    SELECT f.bikes_available bikes,f.docks_available docks,f.bikes_available+f.bikes_disabled+f.docks_available+f.docks_disabled capacity,f.source_reported_at observed_at,
           abs(extract(epoch FROM (f.source_reported_at-(b.source_reported_at+interval '120 min'))))::integer timing_error,
           f.is_installed AND f.is_renting AND f.is_returning operational,
           EXISTS (SELECT 1 FROM station_availability x WHERE x.station_id=b.station_id AND x.source_reported_at>b.source_reported_at AND x.source_reported_at<=f.source_reported_at AND x.ingested_at<=p.as_of AND x.bikes_available+x.bikes_disabled+x.docks_available+x.docks_disabled<>b.observed_capacity) capacity_changed,
           EXISTS (SELECT 1 FROM station_availability x WHERE x.station_id=b.station_id AND x.source_reported_at>b.source_reported_at AND x.source_reported_at<=f.source_reported_at AND x.ingested_at<=p.as_of AND NOT (x.is_installed AND x.is_renting AND x.is_returning)) had_closure
    FROM station_availability f
    WHERE f.station_id=b.station_id AND f.source_reported_at>b.source_reported_at AND f.source_reported_at<=p.as_of AND f.ingested_at<=p.as_of
      AND f.source_reported_at BETWEEN b.source_reported_at+interval '120 min'-make_interval(secs=>p.tolerance_seconds) AND b.source_reported_at+interval '120 min'+make_interval(secs=>p.tolerance_seconds)
    ORDER BY abs(extract(epoch FROM (f.source_reported_at-(b.source_reported_at+interval '120 min')))),f.source_reported_at LIMIT 1
) l120 ON true
LEFT JOIN LATERAL (
    SELECT f.bikes_available bikes,f.docks_available docks,f.bikes_available+f.bikes_disabled+f.docks_available+f.docks_disabled capacity,f.source_reported_at observed_at,
           abs(extract(epoch FROM (f.source_reported_at-(b.source_reported_at+interval '180 min'))))::integer timing_error,
           f.is_installed AND f.is_renting AND f.is_returning operational,
           EXISTS (SELECT 1 FROM station_availability x WHERE x.station_id=b.station_id AND x.source_reported_at>b.source_reported_at AND x.source_reported_at<=f.source_reported_at AND x.ingested_at<=p.as_of AND x.bikes_available+x.bikes_disabled+x.docks_available+x.docks_disabled<>b.observed_capacity) capacity_changed,
           EXISTS (SELECT 1 FROM station_availability x WHERE x.station_id=b.station_id AND x.source_reported_at>b.source_reported_at AND x.source_reported_at<=f.source_reported_at AND x.ingested_at<=p.as_of AND NOT (x.is_installed AND x.is_renting AND x.is_returning)) had_closure
    FROM station_availability f
    WHERE f.station_id=b.station_id AND f.source_reported_at>b.source_reported_at AND f.source_reported_at<=p.as_of AND f.ingested_at<=p.as_of
      AND f.source_reported_at BETWEEN b.source_reported_at+interval '180 min'-make_interval(secs=>p.tolerance_seconds) AND b.source_reported_at+interval '180 min'+make_interval(secs=>p.tolerance_seconds)
    ORDER BY abs(extract(epoch FROM (f.source_reported_at-(b.source_reported_at+interval '180 min')))),f.source_reported_at LIMIT 1
) l180 ON true
"""


if __name__ == "__main__":
    main()
