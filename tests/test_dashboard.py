import json
from pathlib import Path

import httpx
import pytest
from folium import Map

from metrobike_intelligence.dashboard.client import DashboardAPI, DashboardAPIError
from metrobike_intelligence.dashboard.map_interaction import DoubleClickStartSelector
from metrobike_intelligence.dashboard.view_models import (
    GOOD_COLOR,
    LOW_COLOR,
    MEDIUM_COLOR,
    build_map_stations,
    choose_forecast,
    parse_map_click,
    parse_station_click,
    recommendation_status_message,
)


def test_dashboard_client_uses_fastapi_contract() -> None:
    requests = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        payloads = {
            "/health": {"status": "ok"},
            "/stations": {"items": [{"station_id": "1"}]},
            "/forecasts": {"items": [{"horizon_minutes": 60}]},
            "/recommendations": {"status": "ok", "recommendations": []},
            "/stations/1/observations": {"station_id": "1", "items": []},
            "/monitoring": {"overall_state": "available"},
            "/models/metrics": {"status": "available", "items": []},
            "/pipelines/status": {"components": []},
        }
        return httpx.Response(200, json=payloads[request.url.path])

    with DashboardAPI("http://api:8000/", transport=httpx.MockTransport(handler)) as api:
        assert api.health()["status"] == "ok"
        assert api.stations()[0]["station_id"] == "1"
        assert api.forecasts(60)[0]["horizon_minutes"] == 60
        assert (
            api.recommendations(latitude=30.28, longitude=-97.74, mode="pickup")["status"] == "ok"
        )
        assert api.observations("1")["station_id"] == "1"
        assert api.monitoring()["overall_state"] == "available"
        assert api.model_metrics()["status"] == "available"
        assert api.pipeline_status()["components"] == []

    assert requests[1].url.params["limit"] == "200"
    assert requests[2].url.params["horizon_minutes"] == "60"
    assert requests[3].url.params["mode"] == "pickup"
    assert requests[4].url.params["limit"] == "10"
    assert requests[5].url.path == "/monitoring"
    assert requests[6].url.path == "/models/metrics"
    assert requests[7].url.path == "/pipelines/status"


@pytest.mark.parametrize(
    ("response", "message"),
    [
        (httpx.Response(503, json={"detail": "PostgreSQL query failed"}), "503"),
        (httpx.Response(200, content=b"not-json"), "unreadable"),
    ],
)
def test_dashboard_client_surfaces_safe_errors(response: httpx.Response, message: str) -> None:
    transport = httpx.MockTransport(lambda request: response)

    with DashboardAPI("http://api:8000", transport=transport) as api:
        with pytest.raises(DashboardAPIError, match=message):
            api.health()


def test_map_view_model_prefers_fresh_xgboost_and_keeps_observed_values() -> None:
    station = {
        "station_id": "1",
        "name": "UT Station",
        "latitude": 30.2849,
        "longitude": -97.7341,
        "bikes_available": 2,
        "docks_available": 8,
        "is_installed": True,
        "is_renting": True,
        "is_returning": True,
        "freshness_status": "fresh",
    }
    forecasts = [
        {
            "station_id": "1",
            "horizon_minutes": 30,
            "forecast_source": "persistence_baseline",
            "predicted_bikes_available": 3,
            "predicted_docks_available": 7,
            "generated_at": "2026-09-29T21:00:00Z",
            "is_stale": False,
        },
        {
            "station_id": "1",
            "horizon_minutes": 30,
            "forecast_source": "xgboost",
            "predicted_bikes_available": 6,
            "predicted_docks_available": 4,
            "generated_at": "2026-09-29T20:59:00Z",
            "is_stale": False,
        },
    ]

    pickup = build_map_stations([station], forecasts, mode="pickup", horizon_minutes=30)[0]
    returned = build_map_stations([station], forecasts, mode="return", horizon_minutes=30)[0]

    assert pickup["display_inventory"] == 6
    assert pickup["estimate_source"] == "xgboost"
    assert pickup["color"] == GOOD_COLOR
    assert pickup["bikes_available"] == 2
    assert returned["display_inventory"] == 4
    assert returned["color"] == GOOD_COLOR


def test_map_view_model_distinguishes_baseline_observed_and_stale() -> None:
    stations = [
        {
            "station_id": "baseline",
            "name": "Baseline",
            "latitude": 30.28,
            "longitude": -97.74,
            "bikes_available": 1,
            "docks_available": 5,
            "is_installed": True,
            "is_renting": True,
            "is_returning": True,
            "freshness_status": "fresh",
        },
        {
            "station_id": "observed",
            "name": "Observed",
            "latitude": 30.29,
            "longitude": -97.73,
            "bikes_available": 3,
            "docks_available": 7,
            "is_installed": True,
            "is_renting": True,
            "is_returning": True,
            "freshness_status": "fresh",
        },
        {
            "station_id": "stale",
            "name": "Stale",
            "latitude": 30.30,
            "longitude": -97.72,
            "bikes_available": 8,
            "docks_available": 2,
            "is_installed": True,
            "is_renting": True,
            "is_returning": True,
            "freshness_status": "stale",
        },
    ]
    forecasts = [
        {
            "station_id": "baseline",
            "horizon_minutes": 60,
            "forecast_source": "persistence_baseline",
            "predicted_bikes_available": 2,
            "predicted_docks_available": 4,
            "generated_at": "2026-09-29T21:00:00Z",
            "is_stale": False,
        }
    ]

    rows = build_map_stations(stations, forecasts, mode="pickup", horizon_minutes=60)
    indexed = {row["station_id"]: row for row in rows}

    assert indexed["baseline"]["estimate_source"] == "persistence_baseline"
    assert indexed["baseline"]["color"] == MEDIUM_COLOR
    assert indexed["observed"]["estimate_source"] == "observed"
    assert indexed["observed"]["color"] == MEDIUM_COLOR
    assert indexed["stale"]["color"] not in (LOW_COLOR, MEDIUM_COLOR, GOOD_COLOR)


def test_forecast_priority_and_empty_recommendation_explanation() -> None:
    chosen = choose_forecast(
        [
            {
                "forecast_source": "xgboost",
                "generated_at": "2026-09-29T21:00:00Z",
                "is_stale": True,
            },
            {
                "forecast_source": "persistence_baseline",
                "generated_at": "2026-09-29T20:59:00Z",
                "is_stale": False,
            },
        ]
    )
    level, message = recommendation_status_message({"status": "stale_inventory"})

    assert chosen["forecast_source"] == "persistence_baseline"
    assert level == "warning"
    assert "stale" in message


def test_map_ignores_stale_forecast_and_colors_fresh_observed_inventory() -> None:
    station = {
        "station_id": "fresh-observation",
        "name": "Fresh Observation",
        "latitude": 30.28,
        "longitude": -97.74,
        "bikes_available": 6,
        "docks_available": 4,
        "is_installed": True,
        "is_renting": True,
        "is_returning": True,
        "freshness_status": "fresh",
    }
    stale_forecast = {
        "station_id": "fresh-observation",
        "horizon_minutes": 30,
        "forecast_source": "xgboost",
        "predicted_bikes_available": 0,
        "predicted_docks_available": 10,
        "generated_at": "2026-09-29T20:00:00Z",
        "is_stale": True,
    }

    row = build_map_stations(
        [station], [stale_forecast], mode="pickup", horizon_minutes=30
    )[0]

    assert choose_forecast([stale_forecast]) is None
    assert row["forecast"] is None
    assert row["display_inventory"] == 6
    assert row["estimate_source"] == "observed"
    assert row["estimate_source_label"] == "Observed now · no forecast available"
    assert row["is_stale_for_display"] is False
    assert row["color"] == GOOD_COLOR


def test_dashboard_compose_service_connects_to_api() -> None:
    compose = (Path(__file__).parents[1] / "docker-compose.yml").read_text()
    dockerfile = (Path(__file__).parents[1] / "Dockerfile.dashboard").read_text()

    assert "  dashboard:" in compose
    assert 'profiles: ["dashboard"]' in compose
    assert "API_BASE_URL: http://api:8000" in compose
    assert '"${STREAMLIT_SERVER_PORT:-8501}:8501"' in compose
    assert "http://localhost:8501/_stcore/health" in compose
    assert "pip install '.[dashboard]'" in dockerfile


def test_map_click_coordinates_are_validated() -> None:
    assert parse_map_click({"last_clicked": {"lat": 30.2849, "lng": -97.7341}}) == (
        30.2849,
        -97.7341,
    )
    assert parse_map_click({"last_clicked": None}) is None
    assert parse_map_click({"last_clicked": {"lat": 91, "lng": -97.7}}) is None
    assert parse_map_click({"last_clicked": {"lat": "30.2", "lng": -97.7}}) is None


def test_station_click_resolves_stable_id_and_event_count() -> None:
    stations = [
        {"station_id": "station-1", "latitude": 30.2849, "longitude": -97.7341},
        {"station_id": "station-2", "latitude": 30.27, "longitude": -97.74},
    ]

    assert parse_station_click(
        {"selected_station_id": "station-2", "station_click_count": 4},
        stations,
    ) == ("station-2", 4)
    assert parse_station_click(
        {
            "last_object_clicked": {"lat": 30.2849, "lng": -97.7341},
            "last_object_clicked_count": 3,
        },
        stations,
    ) == ("station-1", 3)
    assert parse_station_click(
        {
            "last_object_clicked": {"lat": 30.25, "lng": -97.70},
            "last_object_clicked_count": 1,
        },
        stations,
    ) is None
    assert parse_station_click({"last_object_clicked": None}, stations) is None


def test_map_selector_reserves_double_click_for_start_location() -> None:
    map_view = Map(location=(30.2849, -97.7341), double_click_zoom=False)
    DoubleClickStartSelector(["station-1"]).add_to(map_view)

    rendered = map_view.get_root().render()

    assert '"doubleClickZoom": false' in rendered
    assert 'map.off("click")' in rendered
    assert 'document.addEventListener("click"' in rendered
    assert "map.getContainer().contains(event.target)" in rendered
    assert 'map.on("dblclick", selectStart)' in rendered
    assert 'const stationIds = ["station-1"]' in rendered
    assert "layer instanceof window.L.CircleMarker" in rendered
    assert 'layer.on("click"' in rendered
    assert "selected_station_id: stationId" in rendered
    assert "station_click_count: Date.now()" in rendered
    assert 'mapContainer.addEventListener("click"' in rendered
    assert 'event.target.closest(".leaflet-interactive")' in rendered
    assert "clickedAt - firstClick.clickedAt <= 800" in rendered
    assert "point.distanceTo(firstClick.point) <= 24" in rendered
    assert 'mapContainer.addEventListener("dblclick"' in rendered
    assert "map.mouseEventToLatLng(event)" in rendered
    assert "selectedAt - lastSelectionAt < 100" in rendered
    assert "map.setZoom(zoomBeforeDoubleClick, {animate: false})" in rendered
    assert "window.Streamlit.setComponentValue(selected)" in rendered


def test_dashboard_rerenders_when_map_selection_changes() -> None:
    source = (Path(__file__).parents[1] / "src/metrobike_intelligence/dashboard/app.py").read_text()

    assert 'previous_location = st.session_state.get("map_start_location")' in source
    assert "if clicked_location != previous_location:" in source
    assert 'st.session_state["map_start_location"] = clicked_location' in source
    assert "st.rerun()" in source
    assert '"last_object_clicked_count"' in source
    assert 'st.session_state["selected_station_id"]' in source
    assert 'key=f"show_recommendation_{station_id}"' in source
    assert 'key=f"deselect_station_{station[\'station_id\']}"' in source
    assert 'f"#{item[\'rank\']} · {item[\'name\']}"' in source
    assert 'f"📍 #{item[\'rank\']}' not in source
    assert 'st.expander("Why this rank")' not in source
    assert '.metric("Map stations"' not in source
    assert "recommendation-divider" in source
    assert source.index('key=f"show_recommendation_{station_id}"') < source.index(
        '<div class="recommendation-summary">'
    )
    assert "Double-click an empty area of the map" in source
    assert "on_change=commit_current_map_origin if allow_selection else None" in source
    assert 'st.session_state["map_start_location"] = clicked_location' in source
    assert 'else f"{selected_location[0]:.6f}_{selected_location[1]:.6f}"' in source
    assert 'key="station_explorer_label"' in source
    assert 'st.session_state["station_explorer_label"] = selected_label' in source


def test_mock_payload_is_serializable_for_documented_contract() -> None:
    payload = {"status": "stale_inventory", "recommendations": [], "excluded_reasons": {}}
    assert json.loads(json.dumps(payload)) == payload
