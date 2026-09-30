"""Deterministic presentation transforms for station map data."""

from __future__ import annotations

from collections import defaultdict
from datetime import datetime
from typing import Any

FRESHNESS_COLORS = {
    "unavailable": [148, 163, 184, 205],
    "stale": [100, 116, 139, 205],
}
LOW_COLOR = [239, 68, 68, 225]
MEDIUM_COLOR = [245, 158, 11, 225]
GOOD_COLOR = [16, 185, 129, 225]


def build_map_stations(
    stations: list[dict[str, Any]],
    forecasts: list[dict[str, Any]],
    *,
    mode: str,
    horizon_minutes: int,
) -> list[dict[str, Any]]:
    """Join station facts to the best genuine forecast and derive visual fields."""
    forecasts_by_station: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for forecast in forecasts:
        if forecast.get("horizon_minutes") == horizon_minutes:
            forecasts_by_station[str(forecast["station_id"])].append(forecast)

    output = []
    for station in stations:
        latitude = station.get("latitude")
        longitude = station.get("longitude")
        if latitude is None or longitude is None:
            continue
        forecast = choose_forecast(forecasts_by_station.get(str(station["station_id"]), []))
        observed = station.get("bikes_available" if mode == "pickup" else "docks_available")
        predicted_field = (
            "predicted_bikes_available" if mode == "pickup" else "predicted_docks_available"
        )
        predicted = forecast.get(predicted_field) if forecast else None
        display_inventory = predicted if predicted is not None else observed
        source_key, source_label = estimate_source(forecast, horizon_minutes)
        stale = station.get("freshness_status") in {"stale", "unavailable"} or bool(
            forecast and forecast.get("is_stale")
        )
        operational = _is_operational(station, mode)
        color = availability_color(
            display_inventory,
            freshness_status="stale" if stale else str(station.get("freshness_status")),
            operational=operational,
        )
        output.append(
            {
                **station,
                "latitude": float(latitude),
                "longitude": float(longitude),
                "display_inventory": display_inventory,
                "display_inventory_text": _inventory_text(display_inventory, mode),
                "estimate_source": source_key,
                "estimate_source_label": source_label,
                "forecast": forecast,
                "is_stale_for_display": stale,
                "is_operational_for_mode": operational,
                "color": color,
                "radius": 95 if display_inventory is not None else 70,
                "freshness_label": str(station.get("freshness_status", "unavailable")).title(),
            }
        )
    return output


def choose_forecast(forecasts: list[dict[str, Any]]) -> dict[str, Any] | None:
    """Prefer fresh XGBoost, then a fresh baseline; never display stale forecasts."""
    fresh_forecasts = [forecast for forecast in forecasts if not forecast.get("is_stale")]
    if not fresh_forecasts:
        return None
    source_order = {"xgboost": 0, "persistence_baseline": 1}
    return min(
        fresh_forecasts,
        key=lambda item: (
            source_order.get(str(item.get("forecast_source")), 2),
            -_timestamp_key(item.get("generated_at")),
        ),
    )


def estimate_source(forecast: dict[str, Any] | None, horizon_minutes: int) -> tuple[str, str]:
    if forecast is None:
        return "observed", "Observed now · no forecast available"
    if forecast.get("forecast_source") == "xgboost":
        return "xgboost", f"XGBoost forecast · {horizon_minutes} min"
    return "persistence_baseline", f"Persistence baseline · {horizon_minutes} min"


def availability_color(
    inventory: float | int | None,
    *,
    freshness_status: str,
    operational: bool,
) -> list[int]:
    if not operational:
        return FRESHNESS_COLORS["unavailable"]
    if freshness_status in FRESHNESS_COLORS:
        return FRESHNESS_COLORS[freshness_status]
    if inventory is None or float(inventory) <= 1:
        return LOW_COLOR
    if float(inventory) <= 3:
        return MEDIUM_COLOR
    return GOOD_COLOR


def recommendation_status_message(payload: dict[str, Any]) -> tuple[str, str]:
    status = str(payload.get("status", "unknown"))
    if status == "ok":
        return "success", "Recommendations use fresh station records at walking arrival."
    messages = {
        "stale_inventory": (
            "No recommendation is shown because nearby PostgreSQL inventory is stale."
        ),
        "no_nearby_stations": "No stations are inside the selected walking radius.",
        "insufficient_observations": "Nearby stations do not have enough genuine observations yet.",
        "forecast_horizon_unsupported": (
            "Walking arrival falls outside supported forecast horizons."
        ),
        "no_station_records": "No station records are available from the API.",
        "no_eligible_stations": "No nearby station currently satisfies status and inventory rules.",
    }
    return "warning", messages.get(status, f"Recommendations are unavailable ({status}).")


def parse_map_click(payload: object) -> tuple[float, float] | None:
    """Extract and validate a double-click latitude/longitude from the map component."""
    if not isinstance(payload, dict):
        return None
    clicked = payload.get("last_clicked")
    if not isinstance(clicked, dict):
        return None
    latitude = clicked.get("lat")
    longitude = clicked.get("lng")
    if not isinstance(latitude, (int, float)) or not isinstance(longitude, (int, float)):
        return None
    latitude = float(latitude)
    longitude = float(longitude)
    if not -90 <= latitude <= 90 or not -180 <= longitude <= 180:
        return None
    return latitude, longitude


def parse_station_click(
    payload: object,
    stations: list[dict[str, Any]],
) -> tuple[str, int] | None:
    """Resolve a clicked Folium circle to a stable station ID and event count."""
    if not isinstance(payload, dict):
        return None
    selected_station_id = payload.get("selected_station_id")
    station_click_count = payload.get("station_click_count")
    if (
        isinstance(selected_station_id, str)
        and selected_station_id
        and isinstance(station_click_count, int)
        and station_click_count >= 1
    ):
        known_station_ids = {str(station["station_id"]) for station in stations}
        if selected_station_id in known_station_ids:
            return selected_station_id, station_click_count
    clicked = payload.get("last_object_clicked")
    click_count = payload.get("last_object_clicked_count")
    if not isinstance(clicked, dict) or not isinstance(click_count, int) or click_count < 1:
        return None
    latitude = clicked.get("lat")
    longitude = clicked.get("lng")
    if not isinstance(latitude, (int, float)) or not isinstance(longitude, (int, float)):
        return None
    for station in stations:
        station_latitude = station.get("latitude")
        station_longitude = station.get("longitude")
        if not isinstance(station_latitude, (int, float)) or not isinstance(
            station_longitude, (int, float)
        ):
            continue
        if (
            abs(float(latitude) - float(station_latitude)) <= 1e-6
            and abs(float(longitude) - float(station_longitude)) <= 1e-6
        ):
            return str(station["station_id"]), click_count
    return None


def _is_operational(station: dict[str, Any], mode: str) -> bool:
    if not station.get("is_installed"):
        return False
    return bool(station.get("is_renting" if mode == "pickup" else "is_returning"))


def _inventory_text(value: float | int | None, mode: str) -> str:
    if value is None:
        return "Unavailable"
    noun = "bikes" if mode == "pickup" else "docks"
    return f"{float(value):.1f} {noun}"


def _timestamp_key(value: object) -> float:
    if not isinstance(value, str):
        return 0.0
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()
    except ValueError:
        return 0.0
