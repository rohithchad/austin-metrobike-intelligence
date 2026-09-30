"""Rank nearby pickup or return stations for a user's estimated walking arrival."""

from __future__ import annotations

import argparse
import json
import math
from collections import Counter
from dataclasses import asdict, dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from typing import Literal

from metrobike_intelligence.collector.gbfs import AustinGBFSClient, StationSnapshot
from metrobike_intelligence.ml.features import HORIZONS
from metrobike_intelligence.storage.postgres import connect

EARTH_RADIUS_METERS = 6_371_008.8
DEFAULT_WALKING_SPEED_METERS_PER_SECOND = 1.4
DEFAULT_ROUTE_FACTOR = 1.2
DEFAULT_MAX_DISTANCE_METERS = 2_000
DEFAULT_MAX_SOURCE_AGE_SECONDS = 180
DEFAULT_MAX_FORECAST_AGE_SECONDS = 180
DEFAULT_MAX_ARRIVAL_MINUTES = max(HORIZONS)
DEFAULT_HORIZON_TOLERANCE_MINUTES = 15
DEFAULT_MINIMUM_OBSERVATIONS = 2
DISTANCE_WEIGHT = 0.49
RISK_WEIGHT = 0.26
INVENTORY_WEIGHT = 0.18
FRESHNESS_WEIGHT = 0.07
SHORTAGE_THRESHOLD = 1


class RecommendationMode(StrEnum):
    PICKUP = "pickup"
    RETURN = "return"


@dataclass(frozen=True)
class ForecastEstimate:
    horizon_minutes: int
    source: Literal["xgboost", "persistence_baseline"]
    generated_at: datetime
    source_observation_id: int
    predicted_bikes: float
    predicted_docks: float
    bike_shortage_risk: float | None = None
    dock_shortage_risk: float | None = None
    model_version: str | None = None


@dataclass(frozen=True)
class StationCandidate:
    station_id: str
    name: str
    latitude: float
    longitude: float
    observation_id: int
    source_status_updated_at: datetime
    bikes_available: int
    docks_available: int
    is_installed: bool
    is_renting: bool
    is_returning: bool
    observation_count: int
    forecasts: tuple[ForecastEstimate, ...] = ()


@dataclass(frozen=True)
class SelectedEstimate:
    source: str
    horizon_minutes: int | None
    predicted_inventory: float
    risk: float
    risk_method: str
    model_version: str | None


@dataclass(frozen=True)
class StationRecommendation:
    rank: int
    station_id: str
    name: str
    latitude: float
    longitude: float
    distance_meters: int
    estimated_walk_minutes: int
    estimated_arrival_at: datetime
    forecast_source: str
    forecast_horizon_minutes: int | None
    model_version: str | None
    predicted_inventory_at_arrival: float
    risk: float
    risk_label: str
    source_age_seconds: int
    score: float
    explanations: tuple[str, ...]


@dataclass(frozen=True)
class RecommendationResult:
    status: str
    mode: str
    requested_at: datetime
    nearby_station_count: int
    eligible_station_count: int
    recommendations: tuple[StationRecommendation, ...]
    excluded_reasons: dict[str, int]


def haversine_distance_meters(
    latitude_a: float,
    longitude_a: float,
    latitude_b: float,
    longitude_b: float,
) -> float:
    """Calculate great-circle distance between two WGS84 coordinates."""
    _validate_coordinates(latitude_a, longitude_a)
    _validate_coordinates(latitude_b, longitude_b)
    lat_a, lat_b = math.radians(latitude_a), math.radians(latitude_b)
    delta_latitude = lat_b - lat_a
    delta_longitude = math.radians(longitude_b - longitude_a)
    haversine = (
        math.sin(delta_latitude / 2) ** 2
        + math.cos(lat_a) * math.cos(lat_b) * math.sin(delta_longitude / 2) ** 2
    )
    return 2 * EARTH_RADIUS_METERS * math.asin(min(1.0, math.sqrt(haversine)))


def estimate_walking_trip(
    direct_distance_meters: float,
    *,
    route_factor: float = DEFAULT_ROUTE_FACTOR,
    walking_speed_meters_per_second: float = DEFAULT_WALKING_SPEED_METERS_PER_SECOND,
) -> tuple[float, int]:
    """Estimate route distance and whole walking minutes from straight-line distance."""
    if direct_distance_meters < 0:
        raise ValueError("distance cannot be negative")
    if route_factor < 1:
        raise ValueError("route factor must be at least 1")
    if walking_speed_meters_per_second <= 0:
        raise ValueError("walking speed must be positive")
    route_distance = direct_distance_meters * route_factor
    walk_minutes = math.ceil(route_distance / walking_speed_meters_per_second / 60)
    return route_distance, walk_minutes


def heuristic_shortage_risk(inventory: float) -> float:
    """Return an uncalibrated logistic margin risk for persistence fallback estimates."""
    margin_center = SHORTAGE_THRESHOLD + 0.5
    return 1.0 / (1.0 + math.exp(1.5 * (float(inventory) - margin_center)))


def recommend_stations(
    candidates: tuple[StationCandidate, ...],
    *,
    user_latitude: float,
    user_longitude: float,
    mode: RecommendationMode | str,
    requested_at: datetime,
    max_distance_meters: float = DEFAULT_MAX_DISTANCE_METERS,
    max_source_age_seconds: int = DEFAULT_MAX_SOURCE_AGE_SECONDS,
    max_forecast_age_seconds: int = DEFAULT_MAX_FORECAST_AGE_SECONDS,
    maximum_arrival_minutes: int = DEFAULT_MAX_ARRIVAL_MINUTES,
    horizon_tolerance_minutes: int = DEFAULT_HORIZON_TOLERANCE_MINUTES,
    minimum_observations: int = DEFAULT_MINIMUM_OBSERVATIONS,
    top_n: int = 3,
) -> RecommendationResult:
    """Return the top eligible stations and explicit exclusion counts."""
    selected_mode = RecommendationMode(mode)
    _validate_coordinates(user_latitude, user_longitude)
    if requested_at.tzinfo is None:
        raise ValueError("requested_at must include a timezone")
    if max_distance_meters <= 0 or max_source_age_seconds <= 0:
        raise ValueError("distance and freshness limits must be positive")
    if max_forecast_age_seconds <= 0 or maximum_arrival_minutes <= 0:
        raise ValueError("forecast age and arrival limits must be positive")
    if horizon_tolerance_minutes < 0 or minimum_observations < 1 or top_n < 1:
        raise ValueError("tolerance must be nonnegative and counts must be positive")
    requested_at = requested_at.astimezone(UTC)
    excluded: Counter[str] = Counter()
    nearby_count = 0
    scored: list[StationRecommendation] = []

    for station in candidates:
        try:
            direct_distance = haversine_distance_meters(
                user_latitude,
                user_longitude,
                station.latitude,
                station.longitude,
            )
        except ValueError:
            excluded["invalid_station_coordinates"] += 1
            continue
        route_distance, walk_minutes = estimate_walking_trip(direct_distance)
        if route_distance > max_distance_meters:
            excluded["outside_search_radius"] += 1
            continue
        nearby_count += 1
        operational_reason = _operational_exclusion(station, selected_mode)
        if operational_reason:
            excluded[operational_reason] += 1
            continue
        source_age = int((requested_at - station.source_status_updated_at).total_seconds())
        if source_age < -60:
            excluded["invalid_future_source_timestamp"] += 1
            continue
        source_age = max(0, source_age)
        if source_age > max_source_age_seconds:
            excluded["stale_inventory"] += 1
            continue
        if station.observation_count < minimum_observations:
            excluded["insufficient_observations"] += 1
            continue
        if walk_minutes > maximum_arrival_minutes:
            excluded["forecast_horizon_unsupported"] += 1
            continue

        estimate = _select_estimate(
            station,
            mode=selected_mode,
            arrival_minutes=walk_minutes,
            requested_at=requested_at,
            max_forecast_age_seconds=max_forecast_age_seconds,
            horizon_tolerance_minutes=horizon_tolerance_minutes,
        )
        if estimate.predicted_inventory <= 0:
            excluded["predicted_unavailable_at_arrival"] += 1
            continue
        distance_score = max(0.0, 1.0 - route_distance / max_distance_meters)
        inventory_score = min(1.0, estimate.predicted_inventory / 5.0)
        freshness_score = max(0.0, 1.0 - source_age / max_source_age_seconds)
        score = (
            DISTANCE_WEIGHT * distance_score
            + RISK_WEIGHT * (1.0 - estimate.risk)
            + INVENTORY_WEIGHT * inventory_score
            + FRESHNESS_WEIGHT * freshness_score
        )
        arrival_at = requested_at + _minutes(walk_minutes)
        risk_label = (
            "bike_shortage_risk"
            if selected_mode is RecommendationMode.PICKUP
            else "full_station_risk"
        )
        inventory_word = "bikes" if selected_mode is RecommendationMode.PICKUP else "docks"
        forecast_explanation = _forecast_explanation(estimate, inventory_word, walk_minutes)
        scored.append(
            StationRecommendation(
                rank=0,
                station_id=station.station_id,
                name=station.name,
                latitude=station.latitude,
                longitude=station.longitude,
                distance_meters=round(route_distance),
                estimated_walk_minutes=walk_minutes,
                estimated_arrival_at=arrival_at,
                forecast_source=estimate.source,
                forecast_horizon_minutes=estimate.horizon_minutes,
                model_version=estimate.model_version,
                predicted_inventory_at_arrival=round(estimate.predicted_inventory, 3),
                risk=round(estimate.risk, 6),
                risk_label=risk_label,
                source_age_seconds=source_age,
                score=round(score, 6),
                explanations=(
                    f"{route_distance / 1000:.2f} km estimated walk (~{walk_minutes} min)",
                    forecast_explanation,
                    f"{risk_label.replace('_', ' ')} {estimate.risk:.2f} via "
                    f"{estimate.risk_method}",
                    f"inventory feed is {source_age} seconds old",
                    f"ranking score {score:.3f} combines distance 49%, risk 26%, "
                    "inventory 18%, and freshness 7%",
                ),
            )
        )

    ordered = sorted(scored, key=lambda item: (-item.score, item.distance_meters, item.station_id))
    recommendations = tuple(
        StationRecommendation(**{**asdict(item), "rank": rank})
        for rank, item in enumerate(ordered[:top_n], start=1)
    )
    status = _result_status(candidates, nearby_count, recommendations, excluded)
    return RecommendationResult(
        status=status,
        mode=selected_mode.value,
        requested_at=requested_at,
        nearby_station_count=nearby_count,
        eligible_station_count=len(scored),
        recommendations=recommendations,
        excluded_reasons=dict(sorted(excluded.items())),
    )


def _minutes(value: int) -> timedelta:
    return timedelta(minutes=value)


def _operational_exclusion(station: StationCandidate, mode: RecommendationMode) -> str | None:
    if not station.is_installed:
        return "station_not_installed"
    if mode is RecommendationMode.PICKUP and not station.is_renting:
        return "station_not_renting"
    if mode is RecommendationMode.RETURN and not station.is_returning:
        return "station_not_returning"
    return None


def _select_estimate(
    station: StationCandidate,
    *,
    mode: RecommendationMode,
    arrival_minutes: int,
    requested_at: datetime,
    max_forecast_age_seconds: int,
    horizon_tolerance_minutes: int,
) -> SelectedEstimate:
    nearest_horizon = min(HORIZONS, key=lambda horizon: (abs(horizon - arrival_minutes), horizon))
    horizon_supported = abs(nearest_horizon - arrival_minutes) <= horizon_tolerance_minutes
    valid_forecasts = [
        forecast
        for forecast in station.forecasts
        if horizon_supported
        and forecast.horizon_minutes == nearest_horizon
        and forecast.source_observation_id == station.observation_id
        and 0 <= (requested_at - forecast.generated_at).total_seconds() <= max_forecast_age_seconds
    ]
    source_order = {"xgboost": 0, "persistence_baseline": 1}
    valid_forecasts.sort(
        key=lambda forecast: (source_order[forecast.source], -forecast.generated_at.timestamp())
    )
    if valid_forecasts:
        forecast = valid_forecasts[0]
        inventory = (
            forecast.predicted_bikes
            if mode is RecommendationMode.PICKUP
            else forecast.predicted_docks
        )
        reported_risk = (
            forecast.bike_shortage_risk
            if mode is RecommendationMode.PICKUP
            else forecast.dock_shortage_risk
        )
        risk = reported_risk if reported_risk is not None else heuristic_shortage_risk(inventory)
        risk_method = (
            "model residual estimate"
            if forecast.source == "xgboost" and reported_risk is not None
            else "uncalibrated persistence margin heuristic"
        )
        return SelectedEstimate(
            source=forecast.source,
            horizon_minutes=forecast.horizon_minutes,
            predicted_inventory=float(inventory),
            risk=min(1.0, max(0.0, float(risk))),
            risk_method=risk_method,
            model_version=forecast.model_version,
        )

    inventory = (
        station.bikes_available if mode is RecommendationMode.PICKUP else station.docks_available
    )
    return SelectedEstimate(
        source="persistence_baseline",
        horizon_minutes=None,
        predicted_inventory=float(inventory),
        risk=heuristic_shortage_risk(inventory),
        risk_method="uncalibrated persistence margin heuristic",
        model_version=None,
    )


def _forecast_explanation(
    estimate: SelectedEstimate, inventory_word: str, arrival_minutes: int
) -> str:
    if estimate.source == "xgboost":
        return (
            f"XGBoost {estimate.horizon_minutes}-minute forecast estimates "
            f"{estimate.predicted_inventory:.1f} {inventory_word} for a "
            f"{arrival_minutes}-minute arrival"
        )
    if estimate.horizon_minutes is not None:
        return (
            f"persistence baseline {estimate.horizon_minutes}-minute estimate has "
            f"{estimate.predicted_inventory:.1f} {inventory_word} for a "
            f"{arrival_minutes}-minute arrival"
        )
    return (
        f"explicit persistence baseline holds the current count at "
        f"{estimate.predicted_inventory:.1f} {inventory_word} for arrival"
    )


def _result_status(
    candidates: tuple[StationCandidate, ...],
    nearby_count: int,
    recommendations: tuple[StationRecommendation, ...],
    excluded: Counter[str],
) -> str:
    if recommendations:
        return "ok"
    if not candidates:
        return "no_station_records"
    if nearby_count == 0:
        return "no_nearby_stations"
    for reason in (
        "stale_inventory",
        "insufficient_observations",
        "forecast_horizon_unsupported",
    ):
        if excluded[reason] == nearby_count:
            return reason
    return "no_eligible_stations"


def _validate_coordinates(latitude: float, longitude: float) -> None:
    if not math.isfinite(latitude) or not -90 <= latitude <= 90:
        raise ValueError("latitude must be between -90 and 90")
    if not math.isfinite(longitude) or not -180 <= longitude <= 180:
        raise ValueError("longitude must be between -180 and 180")


def load_recommendation_candidates(
    connection, *, requested_at: datetime
) -> tuple[StationCandidate, ...]:
    """Load latest genuine observations and available versioned forecast estimates."""
    if requested_at.tzinfo is None:
        raise ValueError("requested_at must include a timezone")
    observation_rows = connection.execute(
        """
        WITH latest AS (
            SELECT DISTINCT ON (station_id)
                   id,station_id,source_status_updated_at,bikes_available,docks_available,
                   is_installed,is_renting,is_returning
            FROM station_availability
            WHERE ingested_at <= %s
            ORDER BY station_id,source_reported_at DESC,id DESC
        ), counts AS (
            SELECT station_id,count(*) AS observation_count
            FROM station_availability WHERE ingested_at <= %s GROUP BY station_id
        )
        SELECT s.station_id,coalesce(s.name,s.station_id),s.latitude,s.longitude,
               l.id,l.source_status_updated_at,l.bikes_available,l.docks_available,
               l.is_installed,l.is_renting,l.is_returning,c.observation_count
        FROM stations s
        JOIN latest l ON l.station_id=s.station_id
        JOIN counts c ON c.station_id=s.station_id
        WHERE s.latitude IS NOT NULL AND s.longitude IS NOT NULL
        ORDER BY s.station_id
        """,
        (requested_at, requested_at),
    ).fetchall()
    forecast_rows = connection.execute(
        """
        SELECT DISTINCT ON (f.station_id,f.horizon_minutes,m.algorithm)
               f.station_id,f.horizon_minutes,m.algorithm,m.model_name,m.version,
               f.generated_at,f.source_observation_id,f.predicted_bikes_available,
               f.predicted_docks_available,f.bike_shortage_risk,f.dock_shortage_risk
        FROM forecasts f
        JOIN model_versions m ON m.id=f.model_version_id
        WHERE f.generated_at <= %s AND f.horizon_minutes IS NOT NULL
          AND (m.algorithm='xgboost' OR m.model_name='station-availability-persistence')
        ORDER BY f.station_id,f.horizon_minutes,m.algorithm,f.generated_at DESC,f.id DESC
        """,
        (requested_at,),
    ).fetchall()
    forecasts_by_station: dict[str, list[ForecastEstimate]] = {}
    for row in forecast_rows:
        source = "xgboost" if row[2] == "xgboost" else "persistence_baseline"
        forecasts_by_station.setdefault(str(row[0]), []).append(
            ForecastEstimate(
                horizon_minutes=int(row[1]),
                source=source,
                model_version=str(row[4]),
                generated_at=row[5],
                source_observation_id=int(row[6]),
                predicted_bikes=float(row[7]),
                predicted_docks=float(row[8]),
                bike_shortage_risk=float(row[9]) if row[9] is not None else None,
                dock_shortage_risk=float(row[10]) if row[10] is not None else None,
            )
        )
    return tuple(
        StationCandidate(
            station_id=str(row[0]),
            name=str(row[1]).strip(),
            latitude=float(row[2]),
            longitude=float(row[3]),
            observation_id=int(row[4]),
            source_status_updated_at=row[5],
            bikes_available=int(row[6]),
            docks_available=int(row[7]),
            is_installed=bool(row[8]),
            is_renting=bool(row[9]),
            is_returning=bool(row[10]),
            observation_count=int(row[11]),
            forecasts=tuple(forecasts_by_station.get(str(row[0]), ())),
        )
        for row in observation_rows
    )


def candidates_from_gbfs_snapshot(snapshot: StationSnapshot) -> tuple[StationCandidate, ...]:
    """Build one-observation candidates for genuine live-source validation."""
    metadata_by_id = {station.station_id: station for station in snapshot.metadata}
    candidates = []
    for index, status in enumerate(snapshot.statuses, start=1):
        metadata = metadata_by_id.get(status.station_id)
        if metadata is None:
            continue
        candidates.append(
            StationCandidate(
                station_id=status.station_id,
                name=metadata.display_name.strip(),
                latitude=metadata.latitude,
                longitude=metadata.longitude,
                observation_id=-index,
                source_status_updated_at=snapshot.status.last_updated,
                bikes_available=status.vehicles_available,
                docks_available=status.docks_available,
                is_installed=status.is_installed,
                is_renting=status.is_renting,
                is_returning=status.is_returning,
                observation_count=1,
            )
        )
    return tuple(candidates)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--latitude", type=float, required=True)
    parser.add_argument("--longitude", type=float, required=True)
    parser.add_argument(
        "--mode",
        choices=[mode.value for mode in RecommendationMode],
        required=True,
    )
    parser.add_argument("--requested-at")
    parser.add_argument("--max-distance-meters", type=float, default=DEFAULT_MAX_DISTANCE_METERS)
    parser.add_argument("--minimum-observations", type=int, default=DEFAULT_MINIMUM_OBSERVATIONS)
    parser.add_argument("--live-gbfs", action="store_true")
    parser.add_argument("--database-url")
    args = parser.parse_args()
    requested_at = (
        datetime.fromisoformat(args.requested_at.replace("Z", "+00:00"))
        if args.requested_at
        else datetime.now(UTC)
    )
    if args.live_gbfs:
        with AustinGBFSClient() as client:
            candidates = candidates_from_gbfs_snapshot(client.fetch_snapshot())
    else:
        with connect(args.database_url) as connection:
            candidates = load_recommendation_candidates(connection, requested_at=requested_at)
    result = recommend_stations(
        candidates,
        user_latitude=args.latitude,
        user_longitude=args.longitude,
        mode=args.mode,
        requested_at=requested_at,
        max_distance_meters=args.max_distance_meters,
        minimum_observations=args.minimum_observations,
    )
    print(json.dumps(asdict(result), default=str, sort_keys=True))


if __name__ == "__main__":
    main()
