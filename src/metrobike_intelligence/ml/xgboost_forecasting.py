"""Train, evaluate, version, and serve leakage-safe multi-horizon XGBoost models."""

from __future__ import annotations

import argparse
import json
import math
import os
import shutil
import tempfile
from collections.abc import Callable, Sequence
from dataclasses import asdict, dataclass, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Protocol
from urllib.parse import unquote, urlparse
from uuid import NAMESPACE_URL, UUID, uuid5

from psycopg.types.json import Jsonb

from metrobike_intelligence.ml.baselines import ErrorMetrics, calculate_metrics
from metrobike_intelligence.ml.features import HORIZONS, parse_timestamp
from metrobike_intelligence.storage.postgres import connect, run_migrations

TRAINING_VERSION = "xgboost-multihorizon-v1"
MODEL_NAME = "station-availability-xgboost"
TARGETS = ("bikes", "docks")
DEFAULT_PARAMETERS: dict[str, Any] = {
    "objective": "reg:squarederror",
    "n_estimators": 500,
    "learning_rate": 0.03,
    "max_depth": 6,
    "min_child_weight": 3,
    "subsample": 0.8,
    "colsample_bytree": 0.8,
    "reg_alpha": 0.05,
    "reg_lambda": 1.0,
    "eval_metric": "rmse",
    "early_stopping_rounds": 30,
    "tree_method": "hist",
    "random_state": 20260929,
    "n_jobs": 1,
}

NUMERIC_FEATURES = (
    "austin_iso_weekday",
    "austin_hour",
    "observed_capacity",
    "current_bikes_available",
    "current_docks_available",
    "current_bikes_disabled",
    "current_docks_disabled",
    "is_installed",
    "is_renting",
    "is_returning",
    "origin_is_operational",
    "seconds_since_previous",
    "previous_observed_capacity",
    "capacity_changed_since_previous",
    "lag_1_bikes_available",
    "lag_1_docks_available",
    "lag_2_bikes_available",
    "lag_2_docks_available",
    "lag_3_bikes_available",
    "lag_3_docks_available",
    "bikes_change_per_hour",
    "docks_change_per_hour",
    "observations_30m",
    "avg_bikes_30m",
    "avg_docks_30m",
    "observations_60m",
    "avg_bikes_60m",
    "avg_docks_60m",
    "observations_180m",
    "avg_bikes_180m",
    "avg_docks_180m",
    "min_bikes_180m",
    "max_bikes_180m",
    "prior_trip_departures_same_dow_hour",
    "prior_trip_arrivals_same_dow_hour",
    "prior_trip_avg_duration_seconds",
)


class Regressor(Protocol):
    def fit(self, features, labels, **kwargs): ...

    def predict(self, features): ...

    def save_model(self, path: str | Path) -> None: ...


EstimatorFactory = Callable[[dict[str, Any]], Regressor]
ModelLoader = Callable[[Path], Regressor]


@dataclass(frozen=True)
class TrainingPolicy:
    train_fraction: float = 0.6
    validation_fraction: float = 0.2
    minimum_split_rows: int = 100
    minimum_unique_stations: int = 10
    minimum_origin_span_hours: int = 168

    def validate(self) -> None:
        if self.train_fraction <= 0 or self.validation_fraction <= 0:
            raise ValueError("split fractions must be positive")
        if self.train_fraction + self.validation_fraction >= 1:
            raise ValueError("train and validation fractions must sum to less than 1")
        if self.minimum_split_rows <= 0 or self.minimum_unique_stations <= 0:
            raise ValueError("minimum row and station requirements must be positive")
        if self.minimum_origin_span_hours < 0:
            raise ValueError("minimum origin span cannot be negative")


@dataclass(frozen=True)
class FeatureExample:
    source_observation_id: int
    station_id: str
    feature_at: datetime
    forecast_created_at: datetime
    values: tuple[float, ...]
    observed_capacity: int
    bikes_disabled: int
    docks_disabled: int
    label_at: datetime
    label_bikes: float
    label_docks: float


@dataclass(frozen=True)
class ExampleSplit:
    train: tuple[FeatureExample, ...]
    validation: tuple[FeatureExample, ...]
    test: tuple[FeatureExample, ...]


@dataclass(frozen=True)
class BaselineComparison:
    evaluation_id: UUID | None
    status: str
    validation_metrics: ErrorMetrics | None
    test_metrics: ErrorMetrics | None


@dataclass(frozen=True)
class HorizonResult:
    horizon_minutes: int
    status: str
    insufficiency_reason: str | None
    labeled_rows: int
    train_rows: int
    validation_rows: int
    test_rows: int
    train_stations: int
    validation_stations: int
    test_stations: int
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
    baseline: BaselineComparison


@dataclass(frozen=True)
class TrainingResult:
    training_run_id: UUID
    dataset_id: UUID
    status: str
    model_version_id: UUID | None
    artifact_directory: str | None
    horizons: tuple[HorizonResult, ...]


@dataclass(frozen=True)
class InferenceResult:
    model_version_id: UUID
    dataset_id: UUID
    generated_at: datetime
    stations: int
    forecasts: int


def chronological_split(
    examples: Sequence[FeatureExample], policy: TrainingPolicy
) -> ExampleSplit:
    """Globally split ordered forecast origins so no future origin enters training."""
    policy.validate()
    ordered = sorted(examples, key=lambda row: (row.feature_at, row.station_id))
    train_end = int(len(ordered) * policy.train_fraction)
    validation_end = train_end + int(len(ordered) * policy.validation_fraction)
    return ExampleSplit(
        train=tuple(ordered[:train_end]),
        validation=tuple(ordered[train_end:validation_end]),
        test=tuple(ordered[validation_end:]),
    )


def bound_inventory_prediction(
    bikes: float,
    docks: float,
    *,
    observed_capacity: int,
    bikes_disabled: int,
    docks_disabled: int,
) -> tuple[float, float, float]:
    """Clip predictions and jointly reconcile them to currently usable capacity."""
    usable_capacity = float(max(0, observed_capacity - bikes_disabled - docks_disabled))
    bounded_bikes = min(usable_capacity, max(0.0, float(bikes)))
    bounded_docks = min(usable_capacity, max(0.0, float(docks)))
    total = bounded_bikes + bounded_docks
    if total > usable_capacity and total > 0:
        scale = usable_capacity / total
        bounded_bikes *= scale
        bounded_docks *= scale
    return bounded_bikes, bounded_docks, usable_capacity


def prediction_interval(
    prediction: float, residual_rmse: float, capacity: float, z_score: float = 1.96
) -> tuple[float, float]:
    """Return a clipped residual-scale interval; it is diagnostic, not calibrated."""
    spread = max(0.0, float(residual_rmse)) * z_score
    return max(0.0, prediction - spread), min(capacity, prediction + spread)


def shortage_risk(
    prediction: float, residual_rmse: float, *, threshold: int = 1
) -> float:
    """Estimate P(available <= threshold) under a Gaussian validation-residual model."""
    if threshold < 0:
        raise ValueError("shortage threshold cannot be negative")
    sigma = max(0.0, float(residual_rmse))
    cutoff = float(threshold) + 0.5  # continuity correction for integer inventory
    if sigma <= 1e-12:
        return float(prediction <= threshold)
    z_value = (cutoff - float(prediction)) / sigma
    probability = 0.5 * (1.0 + math.erf(z_value / math.sqrt(2.0)))
    return min(1.0, max(0.0, probability))


def training_identity(
    dataset_id: UUID,
    policy: TrainingPolicy,
    parameters: dict[str, Any],
) -> UUID:
    configuration = json.dumps(
        {"policy": asdict(policy), "parameters": parameters}, sort_keys=True, separators=(",", ":")
    )
    return uuid5(NAMESPACE_URL, f"austin-metrobike:{TRAINING_VERSION}:{dataset_id}:{configuration}")


def train_xgboost_models(
    connection,
    *,
    dataset_id: UUID,
    artifact_root: str | Path,
    policy: TrainingPolicy = TrainingPolicy(),
    parameters: dict[str, Any] | None = None,
    estimator_factory: EstimatorFactory | None = None,
) -> TrainingResult:
    """Assess all horizons and train only when every genuine-data gate passes."""
    policy.validate()
    model_parameters = {**DEFAULT_PARAMETERS, **(parameters or {})}
    dataset = connection.execute(
        "SELECT status FROM feature_dataset_runs WHERE dataset_id=%s", (dataset_id,)
    ).fetchone()
    if dataset is None:
        raise ValueError(f"unknown feature dataset: {dataset_id}")
    if dataset[0] != "succeeded":
        raise ValueError(f"feature dataset is not complete: {dataset_id}")

    run_id = training_identity(dataset_id, policy, model_parameters)
    existing = connection.execute(
        "SELECT status FROM xgboost_training_runs WHERE training_run_id=%s", (run_id,)
    ).fetchone()
    if existing and existing[0] == "succeeded":
        return _load_training_result(connection, run_id)

    examples_by_horizon = {
        horizon: _load_examples(connection, dataset_id, horizon) for horizon in HORIZONS
    }
    splits = {
        horizon: chronological_split(examples, policy)
        for horizon, examples in examples_by_horizon.items()
    }
    assessed = tuple(
        _assess_horizon(
            horizon,
            splits[horizon],
            policy,
            _baseline_comparison(connection, dataset_id, horizon),
        )
        for horizon in HORIZONS
    )
    _start_training_run(connection, run_id, dataset_id, policy, model_parameters)
    if any(result.status == "insufficient_data" for result in assessed):
        with connection.transaction():
            for result in assessed:
                _store_horizon_result(connection, run_id, result)
            connection.execute(
                """
                UPDATE xgboost_training_runs
                SET status='insufficient_data',completed_at=now(),failure_details=NULL
                WHERE training_run_id=%s
                """,
                (run_id,),
            )
        return TrainingResult(run_id, dataset_id, "insufficient_data", None, None, assessed)

    artifact_root_path = Path(artifact_root).resolve()
    artifact_root_path.mkdir(parents=True, exist_ok=True)
    model_version_id = uuid5(NAMESPACE_URL, f"{TRAINING_VERSION}:model:{run_id}")
    final_directory = artifact_root_path / str(model_version_id)
    if final_directory.exists():
        raise RuntimeError(f"model artifact directory already exists: {final_directory}")
    temporary_directory = Path(
        tempfile.mkdtemp(prefix=f".{model_version_id}-", dir=artifact_root_path)
    )
    artifact_promoted = False
    factory = estimator_factory or _xgboost_estimator_factory
    try:
        trained_results, manifest_models, library_version = _fit_all_horizons(
            splits,
            assessed,
            temporary_directory,
            model_parameters,
            factory,
        )
        station_vocabulary = _station_vocabulary(splits)
        manifest = {
            "artifact_version": 1,
            "training_version": TRAINING_VERSION,
            "training_run_id": str(run_id),
            "model_version_id": str(model_version_id),
            "dataset_id": str(dataset_id),
            "algorithm": "xgboost",
            "library_version": library_version,
            "parameters": model_parameters,
            "policy": asdict(policy),
            "numeric_features": list(NUMERIC_FEATURES),
            "station_vocabulary": station_vocabulary,
            "models": manifest_models,
            "shortage_risk": {
                "threshold": 1,
                "method": "Gaussian CDF using validation residual RMSE and continuity correction",
                "calibrated_probability": False,
            },
            "inventory_bounds": (
                "clip to nonnegative current usable capacity; proportionally reconcile "
                "bike+dock sum"
            ),
        }
        (temporary_directory / "manifest.json").write_text(
            json.dumps(manifest, indent=2, sort_keys=True)
        )
        os.replace(temporary_directory, final_directory)
        artifact_promoted = True
        artifact_uri = (final_directory / "manifest.json").as_uri()
        version = f"{TRAINING_VERSION}-{str(model_version_id)[:12]}"
        metrics_payload = {
            str(result.horizon_minutes): {
                "validation": asdict(result.validation_metrics),
                "test": asdict(result.test_metrics),
                "baseline": _baseline_json(result.baseline),
            }
            for result in trained_results
        }
        with connection.transaction():
            connection.execute(
                """
                INSERT INTO model_versions (
                    id,model_name,version,algorithm,artifact_uri,training_started_at,
                    training_finished_at,metrics,parameters
                ) VALUES (%s,%s,%s,'xgboost',%s,now(),now(),%s,%s)
                """,
                (
                    model_version_id,
                    MODEL_NAME,
                    version,
                    artifact_uri,
                    Jsonb(metrics_payload),
                    Jsonb({
                        "training_version": TRAINING_VERSION,
                        "dataset_id": str(dataset_id),
                        "policy": asdict(policy),
                        "xgboost": model_parameters,
                        "library_version": library_version,
                    }),
                ),
            )
            for result in trained_results:
                _store_horizon_result(connection, run_id, result)
            connection.execute(
                """
                UPDATE xgboost_training_runs
                SET status='succeeded',model_version_id=%s,artifact_directory=%s,
                    completed_at=now(),failure_details=NULL
                WHERE training_run_id=%s
                """,
                (model_version_id, str(final_directory), run_id),
            )
        return TrainingResult(
            run_id,
            dataset_id,
            "succeeded",
            model_version_id,
            str(final_directory),
            trained_results,
        )
    except Exception as error:
        if temporary_directory.exists():
            shutil.rmtree(temporary_directory)
        if artifact_promoted and final_directory.exists():
            shutil.rmtree(final_directory)
        with connection.transaction():
            connection.execute(
                """
                UPDATE xgboost_training_runs
                SET status='failed',completed_at=now(),failure_details=%s
                WHERE training_run_id=%s
                """,
                (f"{type(error).__name__}: {error}", run_id),
            )
        raise


def _load_examples(connection, dataset_id: UUID, horizon: int) -> list[FeatureExample]:
    if horizon not in HORIZONS:
        raise ValueError(f"unsupported horizon: {horizon}")
    numeric_columns = ",".join(NUMERIC_FEATURES)
    rows = connection.execute(
        f"""
        SELECT source_observation_id,station_id,feature_at,forecast_created_at,
               {numeric_columns},
               label_observed_at_{horizon}m,label_bikes_{horizon}m,label_docks_{horizon}m
        FROM station_forecast_features
        WHERE dataset_id=%s AND origin_is_operational AND label_trainable_{horizon}m
        ORDER BY feature_at,station_id
        """,  # noqa: S608 - feature columns and horizon are fixed module constants.
        (dataset_id,),
    ).fetchall()
    examples: list[FeatureExample] = []
    feature_count = len(NUMERIC_FEATURES)
    for row in rows:
        values = tuple(_numeric(value) for value in row[4 : 4 + feature_count])
        value_map = dict(zip(NUMERIC_FEATURES, values, strict=True))
        examples.append(
            FeatureExample(
                source_observation_id=int(row[0]),
                station_id=str(row[1]),
                feature_at=row[2],
                forecast_created_at=row[3],
                values=values,
                observed_capacity=int(value_map["observed_capacity"]),
                bikes_disabled=int(value_map["current_bikes_disabled"]),
                docks_disabled=int(value_map["current_docks_disabled"]),
                label_at=row[4 + feature_count],
                label_bikes=float(row[5 + feature_count]),
                label_docks=float(row[6 + feature_count]),
            )
        )
    return examples


def _numeric(value: object) -> float:
    if value is None:
        return math.nan
    return float(value)


def _assess_horizon(
    horizon: int,
    split: ExampleSplit,
    policy: TrainingPolicy,
    baseline: BaselineComparison,
) -> HorizonResult:
    parts = (split.train, split.validation, split.test)
    counts = tuple(len(part) for part in parts)
    stations = tuple(len({row.station_id for row in part}) for part in parts)
    reason = None
    if sum(counts) == 0:
        reason = "no_trainable_labels"
    elif min(counts) < policy.minimum_split_rows:
        reason = f"chronological_split_requires_{policy.minimum_split_rows}_rows_each"
    elif min(stations) < policy.minimum_unique_stations:
        reason = f"chronological_split_requires_{policy.minimum_unique_stations}_stations_each"
    elif _span_hours(split.train) < policy.minimum_origin_span_hours:
        reason = f"training_origin_span_requires_{policy.minimum_origin_span_hours}_hours"
    return HorizonResult(
        horizon_minutes=horizon,
        status="insufficient_data" if reason else "eligible_not_trained",
        insufficiency_reason=reason,
        labeled_rows=sum(counts),
        train_rows=counts[0],
        validation_rows=counts[1],
        test_rows=counts[2],
        train_stations=stations[0],
        validation_stations=stations[1],
        test_stations=stations[2],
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
        validation_metrics=None,
        test_metrics=None,
        baseline=baseline,
    )


def _span_hours(rows: Sequence[FeatureExample]) -> float:
    if len(rows) < 2:
        return 0.0
    return (rows[-1].feature_at - rows[0].feature_at).total_seconds() / 3600


def _minimum_time(rows: Sequence[FeatureExample], field: str) -> datetime | None:
    return min((getattr(row, field) for row in rows), default=None)


def _maximum_time(rows: Sequence[FeatureExample], field: str) -> datetime | None:
    return max((getattr(row, field) for row in rows), default=None)


def _baseline_comparison(
    connection, dataset_id: UUID, horizon: int
) -> BaselineComparison:
    row = connection.execute(
        """
        SELECT r.evaluation_id,r.status,
               r.validation_bikes_mae,r.validation_bikes_rmse,
               r.validation_docks_mae,r.validation_docks_rmse,
               r.test_bikes_mae,r.test_bikes_rmse,r.test_docks_mae,r.test_docks_rmse
        FROM baseline_evaluation_results r
        JOIN baseline_evaluation_runs e USING (evaluation_id)
        WHERE e.dataset_id=%s AND r.horizon_minutes=%s
          AND r.baseline_name='persistence'
        ORDER BY e.created_at DESC LIMIT 1
        """,
        (dataset_id, horizon),
    ).fetchone()
    if row is None:
        return BaselineComparison(None, "missing", None, None)
    validation = ErrorMetrics(*map(float, row[2:6])) if row[2] is not None else None
    test = ErrorMetrics(*map(float, row[6:10])) if row[6] is not None else None
    return BaselineComparison(row[0], str(row[1]), validation, test)


def _start_training_run(
    connection,
    run_id: UUID,
    dataset_id: UUID,
    policy: TrainingPolicy,
    parameters: dict[str, Any],
) -> None:
    with connection.transaction():
        connection.execute(
            """
            INSERT INTO xgboost_training_runs (
                training_run_id,dataset_id,training_version,status,train_fraction,
                validation_fraction,minimum_split_rows,minimum_unique_stations,
                minimum_origin_span_hours,parameters
            ) VALUES (%s,%s,%s,'running',%s,%s,%s,%s,%s,%s)
            ON CONFLICT (training_run_id) DO UPDATE SET
                status='running',model_version_id=NULL,artifact_directory=NULL,
                failure_details=NULL,started_at=now(),completed_at=NULL
            """,
            (
                run_id,
                dataset_id,
                TRAINING_VERSION,
                policy.train_fraction,
                policy.validation_fraction,
                policy.minimum_split_rows,
                policy.minimum_unique_stations,
                policy.minimum_origin_span_hours,
                Jsonb(parameters),
            ),
        )
        connection.execute(
            "DELETE FROM xgboost_horizon_results WHERE training_run_id=%s", (run_id,)
        )


def _station_vocabulary(splits: dict[int, ExampleSplit]) -> list[str]:
    return sorted(
        {
            row.station_id
            for split in splits.values()
            for row in split.train
        }
    )


def _matrix(examples: Sequence[FeatureExample], station_vocabulary: Sequence[str]):
    import numpy as np

    station_index = {station_id: index for index, station_id in enumerate(station_vocabulary)}
    matrix = np.zeros((len(examples), len(NUMERIC_FEATURES) + len(station_vocabulary)))
    matrix[:, : len(NUMERIC_FEATURES)] = np.asarray(
        [row.values for row in examples], dtype=float
    )
    for row_index, row in enumerate(examples):
        index = station_index.get(row.station_id)
        if index is not None:
            matrix[row_index, len(NUMERIC_FEATURES) + index] = 1.0
    return matrix


def _fit_all_horizons(
    splits: dict[int, ExampleSplit],
    assessed: tuple[HorizonResult, ...],
    artifact_directory: Path,
    parameters: dict[str, Any],
    factory: EstimatorFactory,
) -> tuple[tuple[HorizonResult, ...], dict[str, Any], str]:
    import numpy as np

    station_vocabulary = _station_vocabulary(splits)
    trained_results: list[HorizonResult] = []
    manifest_models: dict[str, Any] = {}
    library_version = "injected-test-estimator"
    if factory is _xgboost_estimator_factory:
        import xgboost

        library_version = xgboost.__version__
    for assessed_result in assessed:
        horizon = assessed_result.horizon_minutes
        split = splits[horizon]
        train_matrix = _matrix(split.train, station_vocabulary)
        validation_matrix = _matrix(split.validation, station_vocabulary)
        test_matrix = _matrix(split.test, station_vocabulary)
        all_fit_examples = split.train + split.validation
        all_fit_matrix = _matrix(all_fit_examples, station_vocabulary)
        evaluation_predictions: dict[str, tuple[Any, Any]] = {}
        production_models: dict[str, Regressor] = {}
        best_trees: dict[str, int] = {}
        for target in TARGETS:
            training_labels = np.asarray(
                [getattr(row, f"label_{target}") for row in split.train], dtype=float
            )
            validation_labels = np.asarray(
                [getattr(row, f"label_{target}") for row in split.validation], dtype=float
            )
            estimator = factory(dict(parameters))
            estimator.fit(
                train_matrix,
                training_labels,
                eval_set=[(validation_matrix, validation_labels)],
                verbose=False,
            )
            evaluation_predictions[target] = (
                estimator.predict(validation_matrix),
                estimator.predict(test_matrix),
            )
            best_iteration = getattr(estimator, "best_iteration", None)
            tree_count = int(best_iteration) + 1 if best_iteration is not None else int(
                parameters["n_estimators"]
            )
            best_trees[target] = tree_count
            production_parameters = {
                **parameters,
                "n_estimators": tree_count,
            }
            production_parameters.pop("early_stopping_rounds", None)
            production = factory(production_parameters)
            production_labels = np.asarray(
                [getattr(row, f"label_{target}") for row in all_fit_examples], dtype=float
            )
            production.fit(all_fit_matrix, production_labels, verbose=False)
            production_models[target] = production

        validation_predictions = _bounded_predictions(
            split.validation,
            evaluation_predictions["bikes"][0],
            evaluation_predictions["docks"][0],
        )
        test_predictions = _bounded_predictions(
            split.test,
            evaluation_predictions["bikes"][1],
            evaluation_predictions["docks"][1],
        )
        validation_metrics = calculate_metrics(validation_predictions)
        test_metrics = calculate_metrics(test_predictions)
        trained_result = replace(
            assessed_result,
            status="trained",
            validation_metrics=validation_metrics,
            test_metrics=test_metrics,
        )
        trained_results.append(trained_result)
        horizon_manifest: dict[str, Any] = {}
        for target in TARGETS:
            filename = f"{horizon}m-{target}.json"
            production_models[target].save_model(artifact_directory / filename)
            horizon_manifest[target] = {
                "file": filename,
                "best_tree_count": best_trees[target],
                "validation_residual_rmse": getattr(
                    validation_metrics, f"{target}_rmse"
                ),
            }
        manifest_models[str(horizon)] = horizon_manifest
    return tuple(trained_results), manifest_models, library_version


def _bounded_predictions(
    examples: Sequence[FeatureExample], bike_predictions, dock_predictions
) -> list[tuple[FeatureExample, float, float]]:
    output: list[tuple[FeatureExample, float, float]] = []
    for row, bikes, docks in zip(examples, bike_predictions, dock_predictions, strict=True):
        bounded_bikes, bounded_docks, _ = bound_inventory_prediction(
            bikes,
            docks,
            observed_capacity=row.observed_capacity,
            bikes_disabled=row.bikes_disabled,
            docks_disabled=row.docks_disabled,
        )
        output.append((row, bounded_bikes, bounded_docks))
    return output


def _xgboost_estimator_factory(parameters: dict[str, Any]) -> Regressor:
    try:
        import xgboost
    except (ImportError, OSError) as error:
        raise RuntimeError(
            "XGBoost runtime unavailable; use the Docker xgboost-train service "
            "or install the platform OpenMP runtime"
        ) from error
    return NativeXGBoostRegressor(xgboost, parameters)


class NativeXGBoostRegressor:
    """Small sklearn-free adapter around the native XGBoost training API."""

    def __init__(self, xgboost_module, parameters: dict[str, Any]) -> None:
        self._xgboost = xgboost_module
        native_parameters = dict(parameters)
        self._num_boost_round = int(native_parameters.pop("n_estimators", 500))
        self._early_stopping_rounds = native_parameters.pop("early_stopping_rounds", None)
        native_parameters["seed"] = native_parameters.pop("random_state", 20260929)
        native_parameters["nthread"] = native_parameters.pop("n_jobs", 1)
        self._parameters = native_parameters
        self._booster = None
        self.best_iteration: int | None = None

    def fit(self, features, labels, **kwargs):
        evaluation_sets = kwargs.get("eval_set") or []
        training = self._xgboost.DMatrix(features, label=labels)
        evaluations = [
            (self._xgboost.DMatrix(matrix, label=targets), f"validation_{index}")
            for index, (matrix, targets) in enumerate(evaluation_sets)
        ]
        self._booster = self._xgboost.train(
            self._parameters,
            training,
            num_boost_round=self._num_boost_round,
            evals=evaluations,
            early_stopping_rounds=(
                self._early_stopping_rounds if evaluations else None
            ),
            verbose_eval=False,
        )
        self.best_iteration = getattr(self._booster, "best_iteration", None)
        return self

    def predict(self, features):
        if self._booster is None:
            raise RuntimeError("model has not been fitted or loaded")
        matrix = self._xgboost.DMatrix(features)
        if self.best_iteration is None:
            return self._booster.predict(matrix)
        return self._booster.predict(matrix, iteration_range=(0, self.best_iteration + 1))

    def save_model(self, path: str | Path) -> None:
        if self._booster is None:
            raise RuntimeError("model has not been fitted")
        self._booster.save_model(str(path))

    def load_model(self, path: str | Path) -> None:
        self._booster = self._xgboost.Booster()
        self._booster.load_model(str(path))
        self.best_iteration = None


def _baseline_json(comparison: BaselineComparison) -> dict[str, Any]:
    return {
        "evaluation_id": str(comparison.evaluation_id) if comparison.evaluation_id else None,
        "status": comparison.status,
        "validation": asdict(comparison.validation_metrics)
        if comparison.validation_metrics
        else None,
        "test": asdict(comparison.test_metrics) if comparison.test_metrics else None,
    }


def _store_horizon_result(connection, run_id: UUID, result: HorizonResult) -> None:
    validation = result.validation_metrics
    test = result.test_metrics
    baseline_validation = result.baseline.validation_metrics
    baseline_test = result.baseline.test_metrics
    connection.execute(
        """
        INSERT INTO xgboost_horizon_results (
            training_run_id,horizon_minutes,status,insufficiency_reason,labeled_rows,
            train_rows,validation_rows,test_rows,train_stations,validation_stations,
            test_stations,train_origin_start,train_origin_end,validation_origin_start,
            validation_origin_end,test_origin_start,test_origin_end,validation_label_start,
            validation_label_end,test_label_start,test_label_end,validation_bikes_mae,
            validation_bikes_rmse,validation_docks_mae,validation_docks_rmse,
            test_bikes_mae,test_bikes_rmse,test_docks_mae,test_docks_rmse,
            baseline_evaluation_id,baseline_status,baseline_validation_bikes_mae,
            baseline_validation_bikes_rmse,baseline_validation_docks_mae,
            baseline_validation_docks_rmse,baseline_test_bikes_mae,
            baseline_test_bikes_rmse,baseline_test_docks_mae,baseline_test_docks_rmse
        ) VALUES (
            %s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,
            %s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s
        )
        """,
        (
            run_id,
            result.horizon_minutes,
            result.status,
            result.insufficiency_reason,
            result.labeled_rows,
            result.train_rows,
            result.validation_rows,
            result.test_rows,
            result.train_stations,
            result.validation_stations,
            result.test_stations,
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
            result.baseline.evaluation_id,
            result.baseline.status,
            baseline_validation.bikes_mae if baseline_validation else None,
            baseline_validation.bikes_rmse if baseline_validation else None,
            baseline_validation.docks_mae if baseline_validation else None,
            baseline_validation.docks_rmse if baseline_validation else None,
            baseline_test.bikes_mae if baseline_test else None,
            baseline_test.bikes_rmse if baseline_test else None,
            baseline_test.docks_mae if baseline_test else None,
            baseline_test.docks_rmse if baseline_test else None,
        ),
    )


def _load_training_result(connection, run_id: UUID) -> TrainingResult:
    run = connection.execute(
        """
        SELECT dataset_id,status,model_version_id,artifact_directory
        FROM xgboost_training_runs WHERE training_run_id=%s
        """,
        (run_id,),
    ).fetchone()
    if run is None:
        raise ValueError(f"unknown training run: {run_id}")
    results = connection.execute(
        """
        SELECT horizon_minutes,status,insufficiency_reason,labeled_rows,train_rows,
               validation_rows,test_rows,train_stations,validation_stations,test_stations,
               train_origin_start,train_origin_end,validation_origin_start,
               validation_origin_end,test_origin_start,test_origin_end,
               validation_label_start,validation_label_end,test_label_start,test_label_end,
               validation_bikes_mae,validation_bikes_rmse,validation_docks_mae,
               validation_docks_rmse,test_bikes_mae,test_bikes_rmse,test_docks_mae,
               test_docks_rmse,baseline_evaluation_id,baseline_status,
               baseline_validation_bikes_mae,baseline_validation_bikes_rmse,
               baseline_validation_docks_mae,baseline_validation_docks_rmse,
               baseline_test_bikes_mae,baseline_test_bikes_rmse,
               baseline_test_docks_mae,baseline_test_docks_rmse
        FROM xgboost_horizon_results WHERE training_run_id=%s ORDER BY horizon_minutes
        """,
        (run_id,),
    ).fetchall()
    horizons = tuple(_horizon_from_database(row) for row in results)
    return TrainingResult(run_id, run[0], run[1], run[2], run[3], horizons)


def _horizon_from_database(row) -> HorizonResult:
    validation = ErrorMetrics(*map(float, row[20:24])) if row[20] is not None else None
    test = ErrorMetrics(*map(float, row[24:28])) if row[24] is not None else None
    baseline_validation = (
        ErrorMetrics(*map(float, row[30:34])) if row[30] is not None else None
    )
    baseline_test = ErrorMetrics(*map(float, row[34:38])) if row[34] is not None else None
    baseline = BaselineComparison(row[28], row[29], baseline_validation, baseline_test)
    return HorizonResult(*row[:20], validation, test, baseline)


def publish_xgboost_forecasts(
    connection,
    *,
    model_version_id: UUID,
    dataset_id: UUID,
    generated_at: datetime,
    shortage_threshold: int = 1,
    maximum_dataset_age_seconds: int = 180,
    model_loader: ModelLoader | None = None,
) -> InferenceResult:
    """Load a versioned bundle and persist bounded multi-horizon station forecasts."""
    if generated_at.tzinfo is None:
        raise ValueError("generated_at must include a timezone")
    if maximum_dataset_age_seconds <= 0:
        raise ValueError("maximum dataset age must be positive")
    generated_at = generated_at.astimezone(UTC)
    model_row = connection.execute(
        """
        SELECT artifact_uri FROM model_versions
        WHERE id=%s AND model_name=%s AND algorithm='xgboost'
        """,
        (model_version_id, MODEL_NAME),
    ).fetchone()
    if model_row is None:
        raise ValueError(f"unknown XGBoost model version: {model_version_id}")
    dataset_row = connection.execute(
        "SELECT as_of,status FROM feature_dataset_runs WHERE dataset_id=%s", (dataset_id,)
    ).fetchone()
    if dataset_row is None or dataset_row[1] != "succeeded":
        raise ValueError(f"feature dataset is unavailable: {dataset_id}")
    dataset_age = (generated_at - dataset_row[0]).total_seconds()
    if dataset_age < 0 or dataset_age > maximum_dataset_age_seconds:
        raise ValueError(
            f"feature dataset age {int(dataset_age)}s exceeds {maximum_dataset_age_seconds}s"
        )
    manifest_path = _file_uri_path(str(model_row[0]))
    manifest = json.loads(manifest_path.read_text())
    if UUID(manifest["model_version_id"]) != model_version_id:
        raise RuntimeError("artifact model identity does not match database registration")
    if tuple(manifest["numeric_features"]) != NUMERIC_FEATURES:
        raise RuntimeError("artifact feature schema is incompatible with this runtime")
    station_vocabulary = list(manifest["station_vocabulary"])
    rows = _load_inference_examples(connection, dataset_id)
    matrix = _matrix(rows, station_vocabulary)
    loader = model_loader or _xgboost_model_loader
    predictions: dict[int, dict[str, Any]] = {}
    for horizon in HORIZONS:
        predictions[horizon] = {}
        for target in TARGETS:
            model_details = manifest["models"][str(horizon)][target]
            model = loader(manifest_path.parent / model_details["file"])
            predictions[horizon][target] = model.predict(matrix)

    with connection.transaction():
        for index, row in enumerate(rows):
            for horizon in HORIZONS:
                model_details = manifest["models"][str(horizon)]
                bikes, docks, capacity = bound_inventory_prediction(
                    predictions[horizon]["bikes"][index],
                    predictions[horizon]["docks"][index],
                    observed_capacity=row.observed_capacity,
                    bikes_disabled=row.bikes_disabled,
                    docks_disabled=row.docks_disabled,
                )
                bike_rmse = float(model_details["bikes"]["validation_residual_rmse"])
                dock_rmse = float(model_details["docks"]["validation_residual_rmse"])
                bikes_lower, bikes_upper = prediction_interval(bikes, bike_rmse, capacity)
                docks_lower, docks_upper = prediction_interval(docks, dock_rmse, capacity)
                connection.execute(
                    """
                    INSERT INTO forecasts (
                        model_version_id,station_id,generated_at,forecast_for,
                        predicted_bikes_available,predicted_docks_available,
                        horizon_minutes,source_observation_id,predicted_bikes_lower,
                        predicted_bikes_upper,predicted_docks_lower,predicted_docks_upper,
                        bike_shortage_risk,dock_shortage_risk,shortage_threshold
                    ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                    ON CONFLICT (model_version_id,station_id,generated_at,horizon_minutes)
                        WHERE horizon_minutes IS NOT NULL DO UPDATE SET
                        forecast_for=EXCLUDED.forecast_for,
                        predicted_bikes_available=EXCLUDED.predicted_bikes_available,
                        predicted_docks_available=EXCLUDED.predicted_docks_available,
                        source_observation_id=EXCLUDED.source_observation_id,
                        predicted_bikes_lower=EXCLUDED.predicted_bikes_lower,
                        predicted_bikes_upper=EXCLUDED.predicted_bikes_upper,
                        predicted_docks_lower=EXCLUDED.predicted_docks_lower,
                        predicted_docks_upper=EXCLUDED.predicted_docks_upper,
                        bike_shortage_risk=EXCLUDED.bike_shortage_risk,
                        dock_shortage_risk=EXCLUDED.dock_shortage_risk,
                        shortage_threshold=EXCLUDED.shortage_threshold
                    """,
                    (
                        model_version_id,
                        row.station_id,
                        generated_at,
                        generated_at + timedelta(minutes=horizon),
                        bikes,
                        docks,
                        horizon,
                        row.source_observation_id,
                        bikes_lower,
                        bikes_upper,
                        docks_lower,
                        docks_upper,
                        shortage_risk(bikes, bike_rmse, threshold=shortage_threshold),
                        shortage_risk(docks, dock_rmse, threshold=shortage_threshold),
                        shortage_threshold,
                    ),
                )
    return InferenceResult(
        model_version_id,
        dataset_id,
        generated_at,
        len(rows),
        len(rows) * len(HORIZONS),
    )


def _load_inference_examples(connection, dataset_id: UUID) -> list[FeatureExample]:
    numeric_columns = ",".join(NUMERIC_FEATURES)
    rows = connection.execute(
        f"""
        SELECT DISTINCT ON (station_id)
               source_observation_id,station_id,feature_at,forecast_created_at,
               {numeric_columns}
        FROM station_forecast_features
        WHERE dataset_id=%s AND origin_is_operational
        ORDER BY station_id,feature_at DESC,source_observation_id DESC
        """,  # noqa: S608 - feature columns are fixed module constants.
        (dataset_id,),
    ).fetchall()
    output: list[FeatureExample] = []
    feature_count = len(NUMERIC_FEATURES)
    for row in rows:
        values = tuple(_numeric(value) for value in row[4 : 4 + feature_count])
        value_map = dict(zip(NUMERIC_FEATURES, values, strict=True))
        output.append(
            FeatureExample(
                source_observation_id=int(row[0]),
                station_id=str(row[1]),
                feature_at=row[2],
                forecast_created_at=row[3],
                values=values,
                observed_capacity=int(value_map["observed_capacity"]),
                bikes_disabled=int(value_map["current_bikes_disabled"]),
                docks_disabled=int(value_map["current_docks_disabled"]),
                label_at=row[2],
                label_bikes=0,
                label_docks=0,
            )
        )
    return output


def _file_uri_path(uri: str) -> Path:
    parsed = urlparse(uri)
    if parsed.scheme != "file" or parsed.netloc not in ("", "localhost"):
        raise ValueError(f"unsupported local model artifact URI: {uri}")
    return Path(unquote(parsed.path))


def _xgboost_model_loader(path: Path) -> Regressor:
    model = _xgboost_estimator_factory({})
    model.load_model(path)  # type: ignore[attr-defined]
    return model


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


def _latest_model_version_id(connection) -> UUID:
    row = connection.execute(
        """
        SELECT id FROM model_versions
        WHERE model_name=%s AND algorithm='xgboost'
        ORDER BY training_finished_at DESC LIMIT 1
        """,
        (MODEL_NAME,),
    ).fetchone()
    if row is None:
        raise RuntimeError("no trained XGBoost model version exists")
    return row[0]


def _json_training_result(result: TrainingResult) -> dict[str, Any]:
    return {
        "training_run_id": str(result.training_run_id),
        "dataset_id": str(result.dataset_id),
        "status": result.status,
        "model_version_id": str(result.model_version_id) if result.model_version_id else None,
        "artifact_directory": result.artifact_directory,
        "horizons": [
            {
                **asdict(horizon),
                "baseline": _baseline_json(horizon.baseline),
            }
            for horizon in result.horizons
        ],
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database-url")
    subparsers = parser.add_subparsers(dest="command", required=True)
    train_parser = subparsers.add_parser("train")
    train_parser.add_argument("--dataset-id", type=UUID)
    train_parser.add_argument(
        "--artifact-root",
        type=Path,
        default=Path(os.getenv("MODEL_ARTIFACT_DIRECTORY", "artifacts/models")),
    )
    train_parser.add_argument("--minimum-split-rows", type=int, default=100)
    train_parser.add_argument("--minimum-unique-stations", type=int, default=10)
    train_parser.add_argument("--minimum-origin-span-hours", type=int, default=168)
    infer_parser = subparsers.add_parser("infer")
    infer_parser.add_argument("--dataset-id", type=UUID)
    infer_parser.add_argument("--model-version-id", type=UUID)
    infer_parser.add_argument("--generated-at")
    infer_parser.add_argument("--shortage-threshold", type=int, default=1)
    infer_parser.add_argument("--maximum-dataset-age-seconds", type=int, default=180)
    args = parser.parse_args()

    with connect(args.database_url) as connection:
        run_migrations(connection)
        dataset_id = args.dataset_id or _latest_dataset_id(connection)
        if args.command == "train":
            result = train_xgboost_models(
                connection,
                dataset_id=dataset_id,
                artifact_root=args.artifact_root,
                policy=TrainingPolicy(
                    minimum_split_rows=args.minimum_split_rows,
                    minimum_unique_stations=args.minimum_unique_stations,
                    minimum_origin_span_hours=args.minimum_origin_span_hours,
                ),
            )
            payload = _json_training_result(result)
        else:
            generated_at = (
                parse_timestamp(args.generated_at) if args.generated_at else datetime.now(UTC)
            )
            result = publish_xgboost_forecasts(
                connection,
                model_version_id=args.model_version_id or _latest_model_version_id(connection),
                dataset_id=dataset_id,
                generated_at=generated_at,
                shortage_threshold=args.shortage_threshold,
                maximum_dataset_age_seconds=args.maximum_dataset_age_seconds,
            )
            payload = asdict(result)
    print(json.dumps(payload, default=str, sort_keys=True))


if __name__ == "__main__":
    main()
