"""Read-only PostgreSQL queries backing the public HTTP API."""

from __future__ import annotations

from datetime import datetime
from typing import Any

from psycopg.rows import dict_row

STATION_SELECT = """
    SELECT
        s.station_id,s.name,s.latitude,s.longitude,s.capacity,
        c.observed_at,c.source_status_updated_at,c.bikes_available,c.bikes_disabled,
        c.docks_available,c.docks_disabled,c.is_installed,c.is_renting,c.is_returning,
        c.operational_state,c.inventory_state,c.source_age_seconds,
        coalesce(c.freshness_status,'unavailable') AS freshness_status
    FROM stations s
    LEFT JOIN analytics_current_station_availability c USING (station_id)
"""


def fetch_health(connection) -> dict[str, Any]:
    row = _one(
        connection,
        """
        SELECT now() AS checked_at,count(*) AS station_observation_count,
               max(source_status_updated_at) AS latest_source_observation_at,
               CASE
                   WHEN max(source_status_updated_at) IS NULL THEN 'unavailable'
                   WHEN now()-max(source_status_updated_at) <= interval '90 seconds' THEN 'fresh'
                   WHEN now()-max(source_status_updated_at) <= interval '10 minutes' THEN 'delayed'
                   ELSE 'stale'
               END AS data_freshness
        FROM station_availability
        """,
    )
    return {"status": "ok", "database": "ok", **row}


def fetch_stations(
    connection,
    *,
    limit: int,
    offset: int,
    operational_only: bool,
) -> dict[str, Any]:
    where = "WHERE c.is_installed AND c.is_renting AND c.is_returning" if operational_only else ""
    rows = _all(
        connection,
        f"""
        SELECT listed.*,count(*) OVER () AS total
        FROM ({STATION_SELECT} {where}) listed
        ORDER BY listed.name NULLS LAST,listed.station_id
        LIMIT %s OFFSET %s
        """,
        (limit, offset),
    )
    total = int(rows[0]["total"]) if rows else _station_count(connection, operational_only)
    for row in rows:
        row.pop("total")
    return {"total": total, "limit": limit, "offset": offset, "items": rows}


def fetch_station(connection, station_id: str) -> dict[str, Any] | None:
    return _optional(
        connection,
        f"""
        WITH coverage AS (
            SELECT station_id,count(*) AS observation_count,
                   min(source_reported_at) AS first_observed_at,
                   max(source_reported_at) AS latest_observed_at
            FROM station_availability WHERE station_id=%s GROUP BY station_id
        )
        SELECT current.*,s.external_id,s.address,s.is_charging_station,s.is_virtual_station,
               s.metadata_updated_at,coalesce(v.observation_count,0) AS observation_count,
               v.first_observed_at,v.latest_observed_at
        FROM ({STATION_SELECT} WHERE s.station_id=%s) current
        JOIN stations s USING (station_id)
        LEFT JOIN coverage v USING (station_id)
        """,
        (station_id, station_id),
    )


def station_exists(connection, station_id: str) -> bool:
    return connection.execute(
        "SELECT EXISTS (SELECT 1 FROM stations WHERE station_id=%s)", (station_id,)
    ).fetchone()[0]


def fetch_observations(
    connection,
    *,
    station_id: str,
    start_at: datetime | None,
    end_at: datetime | None,
    limit: int,
    offset: int,
) -> dict[str, Any]:
    conditions = ["station_id=%s"]
    parameters: list[Any] = [station_id]
    if start_at is not None:
        conditions.append("observed_at >= %s")
        parameters.append(start_at)
    if end_at is not None:
        conditions.append("observed_at <= %s")
        parameters.append(end_at)
    where = " AND ".join(conditions)
    rows = _all(
        connection,
        f"""
        SELECT observation_id,station_id,observed_at,source_status_updated_at,ingested_at,
               bikes_available,bikes_disabled,docks_available,docks_disabled,
               is_installed,is_renting,is_returning,operational_state,inventory_state,
               interval_coverage,count(*) OVER () AS total
        FROM analytics_station_inventory_history
        WHERE {where}
        ORDER BY observed_at DESC,observation_id DESC
        LIMIT %s OFFSET %s
        """,
        (*parameters, limit, offset),
    )
    if rows:
        total = int(rows[0]["total"])
        for row in rows:
            row.pop("total")
    else:
        total = _one(
            connection,
            f"SELECT count(*) AS total FROM analytics_station_inventory_history WHERE {where}",
            tuple(parameters),
        )["total"]
    return {
        "station_id": station_id,
        "total": int(total),
        "limit": limit,
        "offset": offset,
        "items": rows,
    }


def fetch_forecasts(
    connection,
    *,
    station_id: str | None,
    horizon_minutes: int | None,
    forecast_source: str | None,
    limit: int,
    offset: int,
) -> dict[str, Any]:
    conditions = ["recency_rank=1"]
    parameters: list[Any] = []
    if station_id is not None:
        conditions.append("station_id=%s")
        parameters.append(station_id)
    if horizon_minutes is not None:
        conditions.append("horizon_minutes=%s")
        parameters.append(horizon_minutes)
    if forecast_source is not None:
        conditions.append("forecast_source=%s")
        parameters.append(forecast_source)
    where = " AND ".join(conditions)
    ranked_forecasts = """
        WITH ranked AS (
            SELECT f.station_id,s.name AS station_name,
                   CASE WHEN m.algorithm='xgboost' THEN 'xgboost'
                        ELSE 'persistence_baseline' END AS forecast_source,
                   m.algorithm,m.id AS model_version_id,m.version AS model_version,
                   f.horizon_minutes,f.generated_at,f.forecast_for,
                   f.predicted_bikes_available,f.predicted_docks_available,
                   f.predicted_bikes_lower,f.predicted_bikes_upper,
                   f.predicted_docks_lower,f.predicted_docks_upper,
                   f.bike_shortage_risk,f.dock_shortage_risk,f.shortage_threshold,
                   f.source_observation_id,a.source_reported_at AS source_observed_at,
                   a.source_status_updated_at,
                   greatest(
                       0,extract(epoch FROM f.generated_at-a.source_status_updated_at)
                   )::integer AS input_age_at_generation_seconds,
                   greatest(0,extract(epoch FROM now()-f.generated_at))::integer
                       AS forecast_age_seconds,
                   (now()-f.generated_at > interval '180 seconds'
                    OR a.source_status_updated_at IS NULL
                    OR f.generated_at-a.source_status_updated_at > interval '180 seconds')
                       AS is_stale,
                   a.is_installed,a.is_renting,a.is_returning,
                   row_number() OVER (
                       PARTITION BY f.station_id,f.horizon_minutes,
                           CASE WHEN m.algorithm='xgboost' THEN 'xgboost'
                                ELSE 'persistence_baseline' END
                       ORDER BY f.generated_at DESC,f.id DESC
                   ) AS recency_rank
            FROM forecasts f
            JOIN model_versions m ON m.id=f.model_version_id
            JOIN stations s ON s.station_id=f.station_id
            LEFT JOIN station_availability a ON a.id=f.source_observation_id
            WHERE f.horizon_minutes IS NOT NULL
              AND (m.algorithm='xgboost'
                   OR m.model_name='station-availability-persistence')
        )
    """
    rows = _all(
        connection,
        f"""
        {ranked_forecasts}
        SELECT ranked.*,count(*) OVER () AS total FROM ranked
        WHERE {where}
        ORDER BY station_id,horizon_minutes,forecast_source
        LIMIT %s OFFSET %s
        """,
        (*parameters, limit, offset),
    )
    total = (
        int(rows[0]["total"])
        if rows
        else int(
            _one(
                connection,
                f"{ranked_forecasts} SELECT count(*) AS total FROM ranked WHERE {where}",
                tuple(parameters),
            )["total"]
        )
    )
    for row in rows:
        row.pop("recency_rank", None)
        row.pop("total")
    return {"total": total, "limit": limit, "offset": offset, "items": rows}


def fetch_model_metrics(connection) -> dict[str, Any]:
    rows = _all(
        connection,
        """
        WITH latest_baseline AS (
            SELECT evaluation_id FROM baseline_evaluation_runs
            WHERE status='succeeded' ORDER BY completed_at DESC NULLS LAST,created_at DESC LIMIT 1
        ), latest_xgboost AS (
            SELECT training_run_id FROM xgboost_training_runs
            WHERE status <> 'running'
            ORDER BY completed_at DESC NULLS LAST,started_at DESC LIMIT 1
        )
        SELECT 'baseline' AS evaluation_type,r.evaluation_id AS run_id,
               NULL::uuid AS model_version_id,r.baseline_name AS algorithm,
               r.horizon_minutes,r.status,r.insufficiency_reason,r.labeled_rows,
               r.train_rows,r.validation_rows,r.test_rows,
               r.validation_bikes_mae,r.validation_bikes_rmse,
               r.validation_docks_mae,r.validation_docks_rmse,
               r.test_bikes_mae,r.test_bikes_rmse,r.test_docks_mae,r.test_docks_rmse
        FROM baseline_evaluation_results r
        JOIN latest_baseline l USING (evaluation_id)
        UNION ALL
        SELECT 'xgboost',r.training_run_id,t.model_version_id,'xgboost',
               r.horizon_minutes,r.status,r.insufficiency_reason,r.labeled_rows,
               r.train_rows,r.validation_rows,r.test_rows,
               r.validation_bikes_mae,r.validation_bikes_rmse,
               r.validation_docks_mae,r.validation_docks_rmse,
               r.test_bikes_mae,r.test_bikes_rmse,r.test_docks_mae,r.test_docks_rmse
        FROM xgboost_horizon_results r
        JOIN xgboost_training_runs t USING (training_run_id)
        JOIN latest_xgboost l USING (training_run_id)
        ORDER BY evaluation_type,algorithm,horizon_minutes
        """,
    )
    return {"status": "available" if rows else "unavailable", "items": rows}


def fetch_pipeline_status(connection) -> dict[str, Any]:
    checked_at = _one(connection, "SELECT now() AS checked_at")["checked_at"]
    components = _all(
        connection,
        """
        SELECT DISTINCT ON (pipeline_name,stage)
               pipeline_name AS component,stage,status,started_at,finished_at,
               records_read,records_written,details
        FROM pipeline_runs
        ORDER BY pipeline_name,stage,started_at DESC
        """,
    )
    components.extend(_derived_pipeline_components(connection))
    return {"checked_at": checked_at, "components": components}


def fetch_monitoring_facts(connection) -> dict[str, Any]:
    """Return durable monitoring facts without inferring external process health."""
    facts = _one(
        connection,
        """
        SELECT
            (SELECT count(*) FROM stations)::bigint AS station_count,
            (SELECT count(*) FROM station_availability)::bigint AS observation_count,
            (SELECT count(*) FROM streaming_event_receipts)::bigint
                AS streaming_receipt_count,
            (SELECT max(source_status_updated_at) FROM station_availability)
                AS latest_source_observation_at,
            (SELECT max(ingested_at) FROM station_availability) AS latest_ingested_at,
            (SELECT max(persisted_at) FROM streaming_event_receipts)
                AS latest_database_write_at,
            (SELECT count(*) FROM model_versions)::bigint AS registered_model_count,
            (SELECT count(*) FROM model_versions WHERE algorithm='xgboost')::bigint
                AS xgboost_model_count,
            (SELECT count(*) FROM forecasts)::bigint AS forecast_count
        """,
    )
    facts["station_states"] = _one(
        connection,
        """
        SELECT jsonb_build_object(
            'available',count(*) FILTER (WHERE freshness_status IN ('fresh','delayed')),
            'stale',count(*) FILTER (WHERE freshness_status='stale'),
            'unavailable',count(*) FILTER (WHERE freshness_status='unavailable')
        ) AS value
        FROM analytics_current_station_availability
        """,
    )["value"]
    latest_model = _optional(
        connection,
        """SELECT model_name,version,algorithm FROM model_versions
           ORDER BY created_at DESC,id DESC LIMIT 1""",
    )
    facts.update(
        {
            "latest_model_name": latest_model["model_name"] if latest_model else None,
            "latest_model_version": latest_model["version"] if latest_model else None,
            "latest_model_algorithm": latest_model["algorithm"] if latest_model else None,
        }
    )
    latest_training = _optional(
        connection,
        """SELECT status,completed_at FROM xgboost_training_runs
           ORDER BY started_at DESC LIMIT 1""",
    )
    facts.update(
        {
            "latest_xgboost_training_status": (
                latest_training["status"] if latest_training else None
            ),
            "latest_xgboost_completed_at": (
                latest_training["completed_at"] if latest_training else None
            ),
        }
    )
    return facts


def _derived_pipeline_components(connection) -> list[dict[str, Any]]:
    components: list[dict[str, Any]] = []
    specifications = (
        (
            "feature_dataset",
            "feature_engineering",
            """SELECT status,created_at AS started_at,completed_at AS finished_at,
                      source_observation_count AS records_read,
                      feature_row_count AS records_written,
                      jsonb_build_object('dataset_id',dataset_id,'as_of',as_of,
                                         'label_coverage',label_coverage) AS details
               FROM feature_dataset_runs ORDER BY created_at DESC LIMIT 1""",
        ),
        (
            "baseline_evaluation",
            "evaluation",
            """SELECT status,created_at AS started_at,completed_at AS finished_at,
                      NULL::bigint AS records_read,NULL::bigint AS records_written,
                      jsonb_build_object('evaluation_id',evaluation_id,
                                         'dataset_id',dataset_id) AS details
               FROM baseline_evaluation_runs ORDER BY created_at DESC LIMIT 1""",
        ),
        (
            "xgboost_training",
            "training",
            """SELECT status,started_at,completed_at AS finished_at,
                      NULL::bigint AS records_read,NULL::bigint AS records_written,
                      jsonb_build_object('training_run_id',training_run_id,
                                         'dataset_id',dataset_id,
                                         'model_version_id',model_version_id,
                                         'failure_details',failure_details) AS details
               FROM xgboost_training_runs ORDER BY started_at DESC LIMIT 1""",
        ),
    )
    for component, stage, query in specifications:
        row = _optional(connection, query)
        if row is not None:
            components.append({"component": component, "stage": stage, **row})
    observation = _one(
        connection,
        """
        SELECT count(*) AS records_written,count(DISTINCT station_id) AS station_count,
               max(source_status_updated_at) AS latest_source_observation_at,
               max(ingested_at) AS latest_ingested_at
        FROM station_availability
        """,
    )
    components.append(
        {
            "component": "station_observations",
            "stage": "postgresql_persistence",
            "status": "available" if observation["records_written"] else "empty",
            "started_at": None,
            "finished_at": observation["latest_ingested_at"],
            "records_read": None,
            "records_written": observation.pop("records_written"),
            "details": observation,
        }
    )
    return components


def _station_count(connection, operational_only: bool) -> int:
    if operational_only:
        return int(
            connection.execute(
                """SELECT count(*) FROM analytics_current_station_availability
                   WHERE is_installed AND is_renting AND is_returning"""
            ).fetchone()[0]
        )
    return int(connection.execute("SELECT count(*) FROM stations").fetchone()[0])


def _all(connection, query: str, parameters: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
    with connection.cursor(row_factory=dict_row) as cursor:
        return list(cursor.execute(query, parameters).fetchall())


def _one(connection, query: str, parameters: tuple[Any, ...] = ()) -> dict[str, Any]:
    row = _optional(connection, query, parameters)
    if row is None:
        raise RuntimeError("database query unexpectedly returned no row")
    return row


def _optional(connection, query: str, parameters: tuple[Any, ...] = ()) -> dict[str, Any] | None:
    with connection.cursor(row_factory=dict_row) as cursor:
        return cursor.execute(query, parameters).fetchone()
