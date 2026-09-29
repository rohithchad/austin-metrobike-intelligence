"""Evaluate leakage-safe baselines and publish app-serving persistence forecasts."""

from __future__ import annotations

import argparse
import json
import math
from collections import defaultdict
from dataclasses import asdict, dataclass
from datetime import UTC, datetime, timedelta
from uuid import NAMESPACE_URL, UUID, uuid5
from zoneinfo import ZoneInfo

from psycopg.types.json import Jsonb

from metrobike_intelligence.ml.features import HORIZONS, parse_timestamp
from metrobike_intelligence.storage.postgres import connect, run_migrations

EVALUATION_VERSION = "baseline-v1"
BASELINES = ("persistence", "recent_rolling_average", "historical_same_hour")
AUSTIN_TIME = ZoneInfo("America/Chicago")
PERSISTENCE_MODEL_ID = uuid5(NAMESPACE_URL, "austin-metrobike:persistence:v1")


@dataclass(frozen=True)
class ForecastExample:
    station_id: str
    feature_at: datetime
    label_at: datetime
    austin_hour: int
    current_bikes: float
    current_docks: float
    rolling_bikes: float | None
    rolling_docks: float | None
    rolling_observations: int
    label_bikes: float
    label_docks: float


@dataclass(frozen=True)
class ChronologicalSplit:
    train: tuple[ForecastExample, ...]
    validation: tuple[ForecastExample, ...]
    test: tuple[ForecastExample, ...]


@dataclass(frozen=True)
class ErrorMetrics:
    bikes_mae: float
    bikes_rmse: float
    docks_mae: float
    docks_rmse: float


@dataclass(frozen=True)
class BaselineResult:
    horizon_minutes: int
    baseline_name: str
    status: str
    insufficiency_reason: str | None
    labeled_rows: int
    train_rows: int
    validation_rows: int
    test_rows: int
    train_prediction_rows: int
    validation_prediction_rows: int
    test_prediction_rows: int
    train_origin_start: datetime | None
    train_origin_end: datetime | None
    validation_origin_start: datetime | None
    validation_origin_end: datetime | None
    test_origin_start: datetime | None
    test_origin_end: datetime | None
    validation_label_start: datetime | None
    validation_label_end: datetime | None
    test_label_start: datetime | None
    test_label_end: datetime | None
    validation_metrics: ErrorMetrics | None
    test_metrics: ErrorMetrics | None


@dataclass(frozen=True)
class EvaluationRun:
    evaluation_id: UUID
    dataset_id: UUID
    results: tuple[BaselineResult, ...]


@dataclass(frozen=True)
class PublicationResult:
    generated_at: datetime
    stations: int
    forecasts: int
    source_max_observed_at: datetime | None


def chronological_split(
    examples: list[ForecastExample],
    *,
    train_fraction: float = 0.6,
    validation_fraction: float = 0.2,
) -> ChronologicalSplit:
    """Split ordered forecast origins without shuffling or station-wise leakage."""
    if train_fraction <= 0 or validation_fraction <= 0:
        raise ValueError("split fractions must be positive")
    if train_fraction + validation_fraction >= 1:
        raise ValueError("train and validation fractions must sum to less than 1")
    ordered = sorted(examples, key=lambda row: (row.feature_at, row.station_id))
    train_end = int(len(ordered) * train_fraction)
    validation_end = train_end + int(len(ordered) * validation_fraction)
    return ChronologicalSplit(
        train=tuple(ordered[:train_end]),
        validation=tuple(ordered[train_end:validation_end]),
        test=tuple(ordered[validation_end:]),
    )


def calculate_metrics(
    predictions: list[tuple[ForecastExample, float, float]],
) -> ErrorMetrics:
    if not predictions:
        raise ValueError("metrics require at least one prediction")
    bikes_errors = [prediction - row.label_bikes for row, prediction, _ in predictions]
    docks_errors = [prediction - row.label_docks for row, _, prediction in predictions]
    return ErrorMetrics(
        bikes_mae=sum(abs(error) for error in bikes_errors) / len(bikes_errors),
        bikes_rmse=math.sqrt(sum(error * error for error in bikes_errors) / len(bikes_errors)),
        docks_mae=sum(abs(error) for error in docks_errors) / len(docks_errors),
        docks_rmse=math.sqrt(sum(error * error for error in docks_errors) / len(docks_errors)),
    )


def evaluation_identity(
    dataset_id: UUID,
    train_fraction: float,
    validation_fraction: float,
    minimum_split_rows: int,
    minimum_history_rows: int,
) -> UUID:
    value = (
        f"austin-metrobike:{EVALUATION_VERSION}:{dataset_id}:{train_fraction}:"
        f"{validation_fraction}:{minimum_split_rows}:{minimum_history_rows}"
    )
    return uuid5(NAMESPACE_URL, value)


def evaluate_baselines(
    connection,
    *,
    dataset_id: UUID,
    train_fraction: float = 0.6,
    validation_fraction: float = 0.2,
    minimum_split_rows: int = 10,
    minimum_history_rows: int = 2,
) -> EvaluationRun:
    """Evaluate all baselines and horizons, retaining explicit insufficiency results."""
    if minimum_split_rows <= 0 or minimum_history_rows <= 0:
        raise ValueError("minimum row requirements must be positive")
    dataset = connection.execute(
        "SELECT status FROM feature_dataset_runs WHERE dataset_id=%s", (dataset_id,)
    ).fetchone()
    if dataset is None:
        raise ValueError(f"unknown feature dataset: {dataset_id}")
    if dataset[0] != "succeeded":
        raise ValueError(f"feature dataset is not complete: {dataset_id}")

    evaluation_id = evaluation_identity(
        dataset_id,
        train_fraction,
        validation_fraction,
        minimum_split_rows,
        minimum_history_rows,
    )
    results: list[BaselineResult] = []
    for horizon in HORIZONS:
        examples = _load_examples(connection, dataset_id, horizon)
        split = chronological_split(
            examples,
            train_fraction=train_fraction,
            validation_fraction=validation_fraction,
        )
        for baseline_name in BASELINES:
            results.append(
                _evaluate_one(
                    split,
                    horizon_minutes=horizon,
                    baseline_name=baseline_name,
                    minimum_split_rows=minimum_split_rows,
                    minimum_history_rows=minimum_history_rows,
                )
            )

    with connection.transaction():
        connection.execute(
            """
            INSERT INTO baseline_evaluation_runs (
                evaluation_id,dataset_id,evaluation_version,train_fraction,
                validation_fraction,minimum_split_rows,minimum_history_rows,status
            ) VALUES (%s,%s,%s,%s,%s,%s,%s,'running')
            ON CONFLICT (evaluation_id) DO UPDATE SET
                status='running',created_at=now(),completed_at=NULL
            """,
            (
                evaluation_id,
                dataset_id,
                EVALUATION_VERSION,
                train_fraction,
                validation_fraction,
                minimum_split_rows,
                minimum_history_rows,
            ),
        )
        connection.execute(
            "DELETE FROM baseline_evaluation_results WHERE evaluation_id=%s",
            (evaluation_id,),
        )
        for result in results:
            _store_result(connection, evaluation_id, result)
        connection.execute(
            """
            UPDATE baseline_evaluation_runs
            SET status='succeeded',completed_at=now()
            WHERE evaluation_id=%s
            """,
            (evaluation_id,),
        )
    return EvaluationRun(evaluation_id, dataset_id, tuple(results))


def _load_examples(connection, dataset_id: UUID, horizon: int) -> list[ForecastExample]:
    if horizon not in HORIZONS:
        raise ValueError(f"unsupported horizon: {horizon}")
    rows = connection.execute(
        f"""
        SELECT station_id,feature_at,label_observed_at_{horizon}m,austin_hour,
               current_bikes_available,current_docks_available,
               avg_bikes_60m,avg_docks_60m,observations_60m,
               label_bikes_{horizon}m,label_docks_{horizon}m
        FROM station_forecast_features
        WHERE dataset_id=%s AND label_trainable_{horizon}m
        ORDER BY feature_at,station_id
        """,  # noqa: S608 - the horizon comes only from the fixed HORIZONS tuple.
        (dataset_id,),
    ).fetchall()
    return [ForecastExample(*row) for row in rows]


def _evaluate_one(
    split: ChronologicalSplit,
    *,
    horizon_minutes: int,
    baseline_name: str,
    minimum_split_rows: int,
    minimum_history_rows: int,
) -> BaselineResult:
    predictions = _predictions(
        split,
        horizon_minutes=horizon_minutes,
        baseline_name=baseline_name,
        minimum_history_rows=minimum_history_rows,
    )
    split_rows = (len(split.train), len(split.validation), len(split.test))
    prediction_rows = tuple(len(part) for part in predictions)
    reason = None
    if sum(split_rows) == 0:
        reason = "no_trainable_labels"
    elif min(split_rows) < minimum_split_rows:
        reason = f"chronological_split_requires_{minimum_split_rows}_rows_each"
    elif min(prediction_rows) < minimum_split_rows:
        reason = f"baseline_requires_{minimum_split_rows}_supported_predictions_each"
    evaluated = reason is None
    return BaselineResult(
        horizon_minutes=horizon_minutes,
        baseline_name=baseline_name,
        status="evaluated" if evaluated else "insufficient_data",
        insufficiency_reason=reason,
        labeled_rows=sum(split_rows),
        train_rows=split_rows[0],
        validation_rows=split_rows[1],
        test_rows=split_rows[2],
        train_prediction_rows=prediction_rows[0],
        validation_prediction_rows=prediction_rows[1],
        test_prediction_rows=prediction_rows[2],
        train_origin_start=_minimum_time(split.train, "feature_at"),
        train_origin_end=_maximum_time(split.train, "feature_at"),
        validation_origin_start=_minimum_time(split.validation, "feature_at"),
        validation_origin_end=_maximum_time(split.validation, "feature_at"),
        test_origin_start=_minimum_time(split.test, "feature_at"),
        test_origin_end=_maximum_time(split.test, "feature_at"),
        validation_label_start=_minimum_time(split.validation, "label_at"),
        validation_label_end=_maximum_time(split.validation, "label_at"),
        test_label_start=_minimum_time(split.test, "label_at"),
        test_label_end=_maximum_time(split.test, "label_at"),
        validation_metrics=calculate_metrics(predictions[1]) if evaluated else None,
        test_metrics=calculate_metrics(predictions[2]) if evaluated else None,
    )


def _predictions(
    split: ChronologicalSplit,
    *,
    horizon_minutes: int,
    baseline_name: str,
    minimum_history_rows: int,
) -> tuple[
    list[tuple[ForecastExample, float, float]],
    list[tuple[ForecastExample, float, float]],
    list[tuple[ForecastExample, float, float]],
]:
    if baseline_name == "persistence":
        return tuple(  # type: ignore[return-value]
            [(row, row.current_bikes, row.current_docks) for row in part]
            for part in (split.train, split.validation, split.test)
        )
    if baseline_name == "recent_rolling_average":
        return tuple(  # type: ignore[return-value]
            [
                (row, row.rolling_bikes, row.rolling_docks)
                for row in part
                if row.rolling_observations >= minimum_history_rows
                and row.rolling_bikes is not None
                and row.rolling_docks is not None
            ]
            for part in (split.train, split.validation, split.test)
        )
    if baseline_name != "historical_same_hour":
        raise ValueError(f"unknown baseline: {baseline_name}")

    history: dict[tuple[str, int], list[tuple[float, float]]] = defaultdict(list)
    training_predictions: list[tuple[ForecastExample, float, float]] = []
    for row in split.train:
        prediction = _same_hour_prediction(
            row, history, horizon_minutes, minimum_history_rows
        )
        if prediction is not None:
            training_predictions.append((row, *prediction))
        history[(row.station_id, row.austin_hour)].append(
            (row.current_bikes, row.current_docks)
        )

    def predict(part: tuple[ForecastExample, ...]):
        output: list[tuple[ForecastExample, float, float]] = []
        for row in part:
            prediction = _same_hour_prediction(
                row, history, horizon_minutes, minimum_history_rows
            )
            if prediction is not None:
                output.append((row, *prediction))
        return output

    return training_predictions, predict(split.validation), predict(split.test)


def _same_hour_prediction(
    row: ForecastExample,
    history: dict[tuple[str, int], list[tuple[float, float]]],
    horizon_minutes: int,
    minimum_history_rows: int,
) -> tuple[float, float] | None:
    target_hour = (row.feature_at + timedelta(minutes=horizon_minutes)).astimezone(
        AUSTIN_TIME
    ).hour
    values = history.get((row.station_id, target_hour), [])
    if len(values) < minimum_history_rows:
        return None
    return (
        sum(value[0] for value in values) / len(values),
        sum(value[1] for value in values) / len(values),
    )


def _minimum_time(rows: tuple[ForecastExample, ...], field: str) -> datetime | None:
    return min((getattr(row, field) for row in rows), default=None)


def _maximum_time(rows: tuple[ForecastExample, ...], field: str) -> datetime | None:
    return max((getattr(row, field) for row in rows), default=None)


def _store_result(connection, evaluation_id: UUID, result: BaselineResult) -> None:
    validation = result.validation_metrics
    test = result.test_metrics
    connection.execute(
        """
        INSERT INTO baseline_evaluation_results (
            evaluation_id,horizon_minutes,baseline_name,status,insufficiency_reason,
            labeled_rows,train_rows,validation_rows,test_rows,train_prediction_rows,
            validation_prediction_rows,test_prediction_rows,train_origin_start,
            train_origin_end,validation_origin_start,validation_origin_end,
            test_origin_start,test_origin_end,validation_label_start,validation_label_end,
            test_label_start,test_label_end,validation_bikes_mae,validation_bikes_rmse,
            validation_docks_mae,validation_docks_rmse,test_bikes_mae,test_bikes_rmse,
            test_docks_mae,test_docks_rmse
        ) VALUES (
            %s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,
            %s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s
        )
        """,
        (
            evaluation_id,
            result.horizon_minutes,
            result.baseline_name,
            result.status,
            result.insufficiency_reason,
            result.labeled_rows,
            result.train_rows,
            result.validation_rows,
            result.test_rows,
            result.train_prediction_rows,
            result.validation_prediction_rows,
            result.test_prediction_rows,
            result.train_origin_start,
            result.train_origin_end,
            result.validation_origin_start,
            result.validation_origin_end,
            result.test_origin_start,
            result.test_origin_end,
            result.validation_label_start,
            result.validation_label_end,
            result.test_label_start,
            result.test_label_end,
            validation.bikes_mae if validation else None,
            validation.bikes_rmse if validation else None,
            validation.docks_mae if validation else None,
            validation.docks_rmse if validation else None,
            test.bikes_mae if test else None,
            test.bikes_rmse if test else None,
            test.docks_mae if test else None,
            test.docks_rmse if test else None,
        ),
    )


def publish_persistence_forecasts(
    connection, *, generated_at: datetime
) -> PublicationResult:
    """Publish five fit-free horizons from each station's latest available observation."""
    if generated_at.tzinfo is None:
        raise ValueError("generated_at must include a timezone")
    generated_at = generated_at.astimezone(UTC)
    source_rows = connection.execute(
        """
        SELECT DISTINCT ON (station_id)
               id,station_id,source_reported_at,bikes_available,docks_available
        FROM station_availability
        WHERE ingested_at <= %s
        ORDER BY station_id,source_reported_at DESC,id DESC
        """,
        (generated_at,),
    ).fetchall()
    with connection.transaction():
        connection.execute(
            """
            INSERT INTO model_versions (
                id,model_name,version,algorithm,artifact_uri,training_started_at,
                training_finished_at,metrics,parameters
            ) VALUES (
                %s,'station-availability-persistence','1','persistence',
                'builtin://station-availability/persistence/v1',%s,%s,%s,%s
            )
            ON CONFLICT (id) DO NOTHING
            """,
            (
                PERSISTENCE_MODEL_ID,
                generated_at,
                generated_at,
                Jsonb({"evaluation": "see baseline_evaluation_results"}),
                Jsonb({"horizons_minutes": list(HORIZONS), "fit_required": False}),
            ),
        )
        for source_id, station_id, _, bikes, docks in source_rows:
            for horizon in HORIZONS:
                forecast_for = generated_at + timedelta(minutes=horizon)
                connection.execute(
                    """
                    INSERT INTO forecasts (
                        model_version_id,station_id,generated_at,forecast_for,
                        predicted_bikes_available,predicted_docks_available,
                        horizon_minutes,source_observation_id
                    ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s)
                    ON CONFLICT (model_version_id,station_id,generated_at,horizon_minutes)
                        WHERE horizon_minutes IS NOT NULL DO UPDATE SET
                        forecast_for=EXCLUDED.forecast_for,
                        predicted_bikes_available=EXCLUDED.predicted_bikes_available,
                        predicted_docks_available=EXCLUDED.predicted_docks_available,
                        horizon_minutes=EXCLUDED.horizon_minutes,
                        source_observation_id=EXCLUDED.source_observation_id
                    """,
                    (
                        PERSISTENCE_MODEL_ID,
                        station_id,
                        generated_at,
                        forecast_for,
                        bikes,
                        docks,
                        horizon,
                        source_id,
                    ),
                )
    source_max = max((row[2] for row in source_rows), default=None)
    return PublicationResult(
        generated_at=generated_at,
        stations=len(source_rows),
        forecasts=len(source_rows) * len(HORIZONS),
        source_max_observed_at=source_max,
    )


def _latest_dataset_id(connection) -> UUID:
    row = connection.execute(
        """
        SELECT dataset_id FROM feature_dataset_runs
        WHERE status='succeeded' ORDER BY as_of DESC LIMIT 1
        """
    ).fetchone()
    if row is None:
        raise RuntimeError("no successful forecasting feature dataset exists")
    return row[0]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database-url")
    parser.add_argument("--dataset-id", type=UUID)
    parser.add_argument("--publish-at", help="ISO-8601 time; defaults to current UTC")
    parser.add_argument("--minimum-split-rows", type=int, default=10)
    parser.add_argument("--minimum-history-rows", type=int, default=2)
    args = parser.parse_args()
    publish_at = parse_timestamp(args.publish_at) if args.publish_at else datetime.now(UTC)
    with connect(args.database_url) as connection:
        run_migrations(connection)
        dataset_id = args.dataset_id or _latest_dataset_id(connection)
        evaluation = evaluate_baselines(
            connection,
            dataset_id=dataset_id,
            minimum_split_rows=args.minimum_split_rows,
            minimum_history_rows=args.minimum_history_rows,
        )
        publication = publish_persistence_forecasts(connection, generated_at=publish_at)
    print(
        json.dumps(
            {
                "evaluation_id": str(evaluation.evaluation_id),
                "dataset_id": str(evaluation.dataset_id),
                "results": [
                    {
                        **asdict(result),
                        "validation_metrics": asdict(result.validation_metrics)
                        if result.validation_metrics
                        else None,
                        "test_metrics": asdict(result.test_metrics)
                        if result.test_metrics
                        else None,
                    }
                    for result in evaluation.results
                ],
                "publication": asdict(publication),
            },
            default=str,
            sort_keys=True,
        )
    )


if __name__ == "__main__":
    main()
