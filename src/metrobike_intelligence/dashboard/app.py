"""Main consumer-facing Austin MetroBike Streamlit application."""

from __future__ import annotations

import os
from datetime import datetime
from html import escape
from typing import Any

import folium
import streamlit as st
from streamlit_folium import st_folium

from metrobike_intelligence.dashboard.client import DashboardAPI, DashboardAPIError
from metrobike_intelligence.dashboard.map_interaction import DoubleClickStartSelector
from metrobike_intelligence.dashboard.view_models import (
    build_map_stations,
    parse_map_click,
    parse_station_click,
    recommendation_status_message,
)

UT_AUSTIN = (30.2849, -97.7341)
START_LOCATIONS = {
    "UT Tower": (30.2862, -97.7394),
    "Speedway & 21st": (30.2839, -97.7363),
    "West Campus": (30.2860, -97.7460),
    "Downtown / Congress": (30.2672, -97.7431),
}
HORIZONS = (30, 60, 90, 120, 180)


st.set_page_config(
    page_title="Austin MetroBike Intelligence",
    page_icon="🚲",
    layout="wide",
    initial_sidebar_state="expanded",
)


@st.cache_data(ttl=15, show_spinner=False)
def load_station_data(api_base_url: str, horizon_minutes: int) -> tuple[dict, list, list]:
    with DashboardAPI(api_base_url) as api:
        return api.health(), api.stations(), api.forecasts(horizon_minutes)


@st.cache_data(ttl=15, show_spinner=False)
def load_recommendations(
    api_base_url: str,
    latitude: float,
    longitude: float,
    mode: str,
) -> dict[str, Any]:
    with DashboardAPI(api_base_url) as api:
        return api.recommendations(latitude=latitude, longitude=longitude, mode=mode)


@st.cache_data(ttl=30, show_spinner=False)
def load_observations(api_base_url: str, station_id: str) -> dict[str, Any]:
    with DashboardAPI(api_base_url) as api:
        return api.observations(station_id, limit=10)


@st.cache_data(ttl=15, show_spinner=False)
def load_monitoring_data(api_base_url: str) -> tuple[dict, dict, dict]:
    with DashboardAPI(api_base_url) as api:
        return api.monitoring(), api.model_metrics(), api.pipeline_status()


def render() -> None:
    api_base_url = os.getenv("API_BASE_URL", "http://localhost:8000")
    _inject_styles()

    with st.sidebar:
        st.caption("METROBIKE AUSTIN")
        view = st.radio(
            "Workspace",
            ("Ride planner", "Developer operations"),
            horizontal=True,
        )

    if view == "Developer operations":
        _monitoring_page(api_base_url)
        return

    _header()
    with st.sidebar:
        st.markdown("### Plan your ride")
        mode_label = st.radio(
            "What do you need?",
            ("Pick up a bike", "Return a bike"),
            horizontal=True,
        )
        mode = "pickup" if mode_label.startswith("Pick") else "return"
        location_method = st.selectbox(
            "Starting location",
            ("Click the map", *START_LOCATIONS, "Custom coordinates"),
        )
        if location_method == "Click the map":
            selected_location = st.session_state.get("map_start_location")
            if selected_location is None:
                st.caption("Double-click anywhere on the map to choose your starting point.")
            else:
                latitude, longitude = selected_location
                st.caption(f"Map selection: {latitude:.5f}, {longitude:.5f}")
                if st.button("Clear map selection", width="stretch"):
                    st.session_state.pop("map_start_location", None)
                    st.session_state["map_revision"] = (
                        int(st.session_state.get("map_revision", 0)) + 1
                    )
                    st.rerun()
        elif location_method == "Custom coordinates":
            latitude = st.number_input(
                "Latitude", min_value=-90.0, max_value=90.0, value=UT_AUSTIN[0], format="%.6f"
            )
            longitude = st.number_input(
                "Longitude",
                min_value=-180.0,
                max_value=180.0,
                value=UT_AUSTIN[1],
                format="%.6f",
            )
            selected_location = (latitude, longitude)
        else:
            selected_location = START_LOCATIONS[location_method]
            latitude, longitude = selected_location
            st.caption(f"{latitude:.5f}, {longitude:.5f}")
        horizon = st.select_slider(
            "Map forecast time",
            options=HORIZONS,
            value=30,
            format_func=lambda minutes: f"+{minutes} min",
        )
        st.caption(
            "Map colors use the selected horizon. Recommendations use each station's "
            "estimated walking arrival time."
        )
        if st.button("Refresh genuine data", width="stretch"):
            st.cache_data.clear()
            st.rerun()

    try:
        with st.spinner("Loading genuine MetroBike observations and forecasts…"):
            health, stations, forecasts = load_station_data(api_base_url, horizon)
    except DashboardAPIError as error:
        st.error(str(error), icon="🚧")
        st.info(
            "The dashboard never substitutes sample stations or predictions. Start the API "
            "service and retry."
        )
        st.stop()

    _health_strip(health, len(forecasts))
    map_stations = build_map_stations(stations, forecasts, mode=mode, horizon_minutes=horizon)
    if not map_stations:
        st.warning("No stations with genuine coordinates are available from the API.")
        st.stop()

    map_column, recommendation_column = st.columns((1.65, 1), gap="large")
    selected_station_id = st.session_state.get("selected_station_id")
    station_by_id = {str(station["station_id"]): station for station in map_stations}
    if selected_station_id not in station_by_id:
        selected_station_id = None
        st.session_state.pop("selected_station_id", None)
    with map_column:
        clicked_location, station_click = _map(
            map_stations,
            selected_location,
            selected_station_id,
            mode,
            horizon,
            allow_selection=location_method == "Click the map",
        )
        if location_method == "Click the map" and clicked_location is not None:
            previous_location = st.session_state.get("map_start_location")
            selected_location = clicked_location
            st.session_state["map_start_location"] = clicked_location
            if clicked_location != previous_location:
                st.rerun()
        if station_click is not None:
            clicked_station_id, click_count = station_click
            event_token = (clicked_station_id, click_count)
            if event_token != st.session_state.get("last_station_click_event"):
                st.session_state["last_station_click_event"] = event_token
                if clicked_station_id == selected_station_id:
                    st.session_state.pop("selected_station_id", None)
                else:
                    st.session_state["selected_station_id"] = clicked_station_id
                st.rerun()
        _legend(mode)
        if selected_station_id is not None:
            if _selected_station_panel(station_by_id[selected_station_id], mode, horizon):
                st.session_state.pop("selected_station_id", None)
                st.rerun()
    with recommendation_column:
        if selected_location is None:
            st.markdown("### Best at your arrival")
            st.info(
                "Double-click an empty area of the map to set your starting location and "
                "see nearby recommendations."
            )
        else:
            latitude, longitude = selected_location
            try:
                with st.spinner("Ranking stations for your arrival…"):
                    recommendations = load_recommendations(
                        api_base_url, latitude, longitude, mode
                    )
            except DashboardAPIError as error:
                st.error(str(error), icon="🚧")
            else:
                recommendation_station_id = _recommendations(
                    recommendations,
                    mode,
                    selected_station_id=selected_station_id,
                )
                if (
                    recommendation_station_id is not None
                    and recommendation_station_id in station_by_id
                    and recommendation_station_id != selected_station_id
                ):
                    st.session_state["selected_station_id"] = recommendation_station_id
                    st.rerun()

    st.divider()
    _station_explorer(
        map_stations,
        api_base_url,
        mode,
        horizon,
        selected_station_id=selected_station_id,
    )


def _monitoring_page(api_base_url: str) -> None:
    st.markdown(
        """
        <div class="page-header developer-header">
          <div class="product-name">DEVELOPER OPERATIONS</div>
          <h1>Pipeline and model health</h1>
          <p>Collector, Kafka, Spark, PostgreSQL, model evidence, and API latency.</p>
        </div>
        """,
        unsafe_allow_html=True,
    )
    with st.sidebar:
        st.caption("No missing operational value is replaced with a sample number.")
        if st.button("Refresh monitoring", width="stretch"):
            st.cache_data.clear()
            st.rerun()
    try:
        with st.spinner("Reading durable pipeline facts and runtime probes…"):
            snapshot, model_metrics, pipeline_status = load_monitoring_data(api_base_url)
    except DashboardAPIError as error:
        st.error(str(error), icon="🚧")
        st.info("Monitoring remains unavailable until the API and PostgreSQL are reachable.")
        return

    _state_notice(
        str(snapshot["overall_state"]),
        f"Monitoring checked {_format_timestamp(snapshot['checked_at'])}",
    )
    collector = snapshot["collector"]
    database = snapshot["database"]
    top = st.columns(5)
    top[0].metric("Collector stations", _metric_value(collector.get("station_count")))
    top[1].metric("Collector observations", _metric_value(collector.get("observation_count")))
    top[2].metric("Collection cycles", _metric_value(collector.get("collection_cycles")))
    top[3].metric("PostgreSQL observations", _metric_value(database.get("observation_count")))
    top[4].metric("Source freshness", str(database.get("state", "unavailable")).upper())

    left, right = st.columns(2, gap="large")
    with left:
        _collector_monitor(collector)
        _database_monitor(database)
    with right:
        _kafka_monitor(snapshot["kafka"])
        _spark_monitor(snapshot["spark"])

    st.divider()
    _model_monitor(snapshot["model"], model_metrics)
    st.divider()
    _pipeline_monitor(pipeline_status)
    st.divider()
    _latency_monitor(snapshot["api_latency"])


def _collector_monitor(payload: dict[str, Any]) -> None:
    with st.container(border=True):
        st.markdown("### Genuine collector")
        _state_notice(str(payload["state"]), str(payload["reason"]))
        columns = st.columns(3)
        columns[0].metric("Cycles", _metric_value(payload.get("collection_cycles")))
        columns[1].metric("Observations", _metric_value(payload.get("observation_count")))
        columns[2].metric("Kafka pending", _metric_value(payload.get("pending_kafka_events")))
        st.caption(
            f"Latest collection: {_format_timestamp(payload.get('latest_collection_at'))} · "
            f"age {_duration(payload.get('freshness_seconds'))} · "
            f"SQLite integrity {payload.get('integrity') or 'unavailable'}"
        )
        st.metric(
            "Quarantined / validation records",
            _metric_value(payload.get("validation_failure_count")),
            help="Includes explicit duplicate station-time observations; it is not hidden.",
        )
        failures = payload.get("validation_failure_counts", {})
        if failures:
            st.dataframe(
                [{"Reason": name, "Count": count} for name, count in sorted(failures.items())],
                width="stretch",
                hide_index=True,
            )


def _database_monitor(payload: dict[str, Any]) -> None:
    with st.container(border=True):
        st.markdown("### PostgreSQL writes")
        _state_notice(str(payload["state"]), str(payload["reason"]))
        states = payload.get("station_states", {})
        columns = st.columns(3)
        columns[0].metric("Available stations", _metric_value(states.get("available")))
        columns[1].metric("Stale stations", _metric_value(states.get("stale")))
        columns[2].metric("Unavailable stations", _metric_value(states.get("unavailable")))
        st.caption(
            f"Latest source: {_format_timestamp(payload.get('latest_source_observation_at'))} · "
            f"latest receipt write: {_format_timestamp(payload.get('latest_database_write_at'))} · "
            f"collector source lag {_duration(payload.get('collector_source_lag_seconds'))}"
        )


def _kafka_monitor(payload: dict[str, Any]) -> None:
    with st.container(border=True):
        st.markdown("### Kafka")
        _state_notice(str(payload["state"]), str(payload["reason"]))
        columns = st.columns(3)
        columns[0].metric("Topic messages", _metric_value(payload.get("message_count")))
        columns[1].metric(
            "Collector pending", _metric_value(payload.get("pending_collector_events"))
        )
        columns[2].metric(
            "Delivery failures", _metric_value(payload.get("failed_collector_events"))
        )
        offsets = payload.get("partition_end_offsets", {})
        st.caption(
            f"Topic: {payload.get('topic')} · partitions: "
            f"{_metric_value(payload.get('partition_count'))} · end offsets: "
            + (", ".join(f"p{key}={value}" for key, value in offsets.items()) or "unavailable")
        )
        st.caption(
            "Oldest pending collector event: "
            f"{_format_timestamp(payload.get('oldest_pending_collector_event_at'))}"
        )


def _spark_monitor(payload: dict[str, Any]) -> None:
    with st.container(border=True):
        st.markdown("### Spark processing")
        _state_notice(str(payload["state"]), str(payload["reason"]))
        columns = st.columns(3)
        columns[0].metric("Accepted files", payload["accepted_parquet_files"])
        columns[1].metric("Quarantine files", payload["quarantine_parquet_files"])
        columns[2].metric("DB receipts", payload["streaming_receipt_count"])
        st.caption(
            f"Latest checkpoint: {_format_timestamp(payload.get('latest_checkpoint_at'))} · "
            f"latest PostgreSQL write: {_format_timestamp(payload.get('latest_database_write_at'))}"
        )


def _model_monitor(model: dict[str, Any], metrics: dict[str, Any]) -> None:
    st.markdown("### Forecast model evidence")
    _state_notice(str(model["state"]), str(model["reason"]))
    columns = st.columns(4)
    columns[0].metric("Registered versions", model["registered_model_count"])
    columns[1].metric("XGBoost versions", model["xgboost_model_count"])
    columns[2].metric("Stored forecasts", model["forecast_count"])
    columns[3].metric(
        "Latest training", model.get("latest_xgboost_training_status") or "UNAVAILABLE"
    )
    st.caption(
        "Latest registered model: "
        f"{model.get('latest_model_name') or 'unavailable'} · "
        f"version {model.get('latest_model_version') or 'unavailable'} · "
        f"{model.get('latest_model_algorithm') or 'unavailable'}"
    )
    rows = []
    for item in metrics.get("items", []):
        rows.append(
            {
                "Type": item["evaluation_type"],
                "Algorithm": item["algorithm"],
                "Horizon": item["horizon_minutes"],
                "State": item["status"],
                "Labels": item["labeled_rows"],
                "Test bikes MAE": item.get("test_bikes_mae"),
                "Test bikes RMSE": item.get("test_bikes_rmse"),
                "Test docks MAE": item.get("test_docks_mae"),
                "Test docks RMSE": item.get("test_docks_rmse"),
                "Reason": item.get("insufficiency_reason"),
            }
        )
    if rows:
        st.dataframe(rows, width="stretch", hide_index=True)
    else:
        st.info("No recorded forecast evaluation metrics are available.")


def _pipeline_monitor(payload: dict[str, Any]) -> None:
    st.markdown("### Durable pipeline run records")
    components = payload.get("components", [])
    if not components:
        st.info("No durable pipeline runs are recorded.")
        return
    st.dataframe(
        [
            {
                "Component": item["component"],
                "Stage": item["stage"],
                "State": item["status"],
                "Started": item.get("started_at"),
                "Finished": item.get("finished_at"),
                "Read": item.get("records_read"),
                "Written": item.get("records_written"),
            }
            for item in components
        ],
        width="stretch",
        hide_index=True,
    )


def _latency_monitor(payload: dict[str, Any]) -> None:
    st.markdown("### Instrumented API latency")
    _state_notice(str(payload["state"]), str(payload["reason"]))
    columns = st.columns(4)
    columns[0].metric("Samples", payload["sample_count"])
    columns[1].metric("Mean", _milliseconds(payload.get("mean_ms")))
    columns[2].metric("p95", _milliseconds(payload.get("p95_ms")))
    columns[3].metric("Server errors", payload["error_count"])
    if payload.get("routes"):
        st.dataframe(payload["routes"], width="stretch", hide_index=True)


def _state_notice(state: str, message: str) -> None:
    label = state.replace("_", " ").upper()
    text = f"{label} · {message}"
    if state == "available":
        st.success(text)
    elif state == "stale":
        st.warning(text)
    elif state == "insufficient_history":
        st.info(text)
    else:
        st.error(text)


def _header() -> None:
    st.markdown(
        """
        <div class="page-header">
          <div class="product-name">MetroBike Austin</div>
          <h1>Plan a reliable pickup or return</h1>
          <p>Live station availability with walking-aware recommendations.</p>
        </div>
        """,
        unsafe_allow_html=True,
    )


def _health_strip(health: dict[str, Any], forecast_count: int) -> None:
    latest = _format_timestamp(health.get("latest_source_observation_at"))
    latest_display = f"{latest[11:16]} UTC" if len(latest) >= 16 else latest
    freshness = str(health.get("data_freshness", "unavailable"))
    columns = st.columns(3)
    columns[0].metric("Available estimates", forecast_count)
    columns[1].metric("Live data", freshness.title())
    columns[2].metric("Updated", latest_display)
    if freshness == "stale":
        st.warning(
            f"PostgreSQL station inventory is stale (latest source {latest}). "
            "Markers remain visible for context, but recommendations are suppressed."
        )


def _map(
    stations: list[dict[str, Any]],
    selected_location: tuple[float, float] | None,
    selected_station_id: str | None,
    mode: str,
    horizon: int,
    *,
    allow_selection: bool,
) -> tuple[tuple[float, float] | None, tuple[str, int] | None]:
    st.markdown(f"### Station map · {mode.title()} · +{horizon} min")
    selected_station = next(
        (station for station in stations if str(station["station_id"]) == selected_station_id),
        None,
    )
    map_view = folium.Map(
        location=(
            (selected_station["latitude"], selected_station["longitude"])
            if selected_station is not None
            else selected_location or UT_AUSTIN
        ),
        zoom_start=15 if selected_station is not None else 13,
        tiles="OpenStreetMap",
        control_scale=True,
        double_click_zoom=False,
    )
    DoubleClickStartSelector([str(station["station_id"]) for station in stations]).add_to(map_view)
    for station in stations:
        is_selected = str(station["station_id"]) == selected_station_id
        color = _color_hex(station["color"])
        tooltip = (
            f"<b>{escape(str(station.get('name') or 'Unnamed station'))}</b><br>"
            f"{escape(str(station['display_inventory_text']))}<br>"
            f"{escape(str(station['estimate_source_label']))}<br>"
            f"Observed: {station.get('bikes_available')} bikes · "
            f"{station.get('docks_available')} docks<br>"
            f"Freshness: {escape(str(station['freshness_label']))}"
        )
        folium.CircleMarker(
            location=(station["latitude"], station["longitude"]),
            radius=13 if is_selected else 8,
            color="#0f172a" if is_selected else "#ffffff",
            weight=5 if is_selected else 2,
            fill=True,
            fill_color=color,
            fill_opacity=0.9,
            tooltip=folium.Tooltip(tooltip),
        ).add_to(map_view)
    if selected_location is not None:
        folium.Marker(
            location=selected_location,
            icon=folium.Icon(color="red", icon="map-marker", prefix="fa"),
            tooltip="Your starting location",
        ).add_to(map_view)
    map_key = _map_component_key(
        selected_location,
        selected_station_id,
        mode,
        horizon,
        allow_selection=allow_selection,
    )

    def commit_current_map_origin() -> None:
        _commit_map_origin(map_key)

    state = st_folium(
        map_view,
        key=map_key,
        height=570,
        use_container_width=True,
        returned_objects=[
            "last_clicked",
            "last_object_clicked",
            "last_object_clicked_count",
        ],
        on_change=commit_current_map_origin if allow_selection else None,
    )
    station_click = parse_station_click(state, stations)
    if allow_selection:
        return parse_map_click(state), station_click
    return selected_location, station_click


def _color_hex(color: list[int]) -> str:
    return "#{:02x}{:02x}{:02x}".format(*color[:3])


def _map_component_key(
    selected_location: tuple[float, float] | None,
    selected_station_id: str | None,
    mode: str,
    horizon: int,
    *,
    allow_selection: bool,
) -> str:
    revision = int(st.session_state.get("map_revision", 0))
    location_token = (
        "unset"
        if selected_location is None
        else f"{selected_location[0]:.6f}_{selected_location[1]:.6f}"
    )
    station_token = selected_station_id or "none"
    selection_token = "selectable" if allow_selection else "fixed"
    return (
        f"station_map_{revision}_{mode}_{horizon}_{selection_token}_"
        f"{location_token}_{station_token}"
    )


def _commit_map_origin(map_key: str) -> None:
    """Persist a map origin before Streamlit starts the component-triggered rerun."""
    map_state = st.session_state.get(map_key)
    clicked_location = parse_map_click(map_state)
    if clicked_location is not None:
        st.session_state["map_start_location"] = clicked_location


def _legend(mode: str) -> None:
    noun = "bikes" if mode == "pickup" else "docks"
    st.markdown(
        f"""
        <div class="legend">
          <span><i style="background:#10b981"></i>4+ {noun}</span>
          <span><i style="background:#f59e0b"></i>2–3 {noun}</span>
          <span><i style="background:#ef4444"></i>0–1 {noun}</span>
          <span><i style="background:#64748b"></i>stale / unavailable / closed</span>
          <span>📍 your start (double-click map)</span>
        </div>
        """,
        unsafe_allow_html=True,
    )


def _recommendations(
    payload: dict[str, Any],
    mode: str,
    *,
    selected_station_id: str | None,
) -> str | None:
    st.markdown("### Best at your arrival")
    level, message = recommendation_status_message(payload)
    if level == "success":
        st.caption(message)
    else:
        st.warning(message)
    recommendations = payload.get("recommendations", [])
    if not recommendations:
        excluded = payload.get("excluded_reasons", {})
        if excluded:
            st.caption(
                "Excluded: "
                + ", ".join(f"{key.replace('_', ' ')} ({value})" for key, value in excluded.items())
            )
        st.info("No eligible recommendation can be made from the current genuine records.")
        return None
    noun = "bikes" if mode == "pickup" else "docks"
    visible_recommendations = recommendations[:3]
    for index, item in enumerate(visible_recommendations):
        station_id = str(item["station_id"])
        source = _source_badge(str(item.get("forecast_source")))
        if st.button(
            f"#{item['rank']} · {item['name']}",
            key=f"show_recommendation_{station_id}",
            width="stretch",
            type="primary" if station_id == selected_station_id else "secondary",
        ):
            return station_id
        st.markdown(
            f"""
            <div class="recommendation-summary">
              <strong>{item["distance_meters"]} m · ~{item["estimated_walk_minutes"]} min</strong>
              <span>{item["predicted_inventory_at_arrival"]:.1f} {noun} ·
              risk {item["risk"]:.0%} · {source}</span>
            </div>
            """,
            unsafe_allow_html=True,
        )
        if index < len(visible_recommendations) - 1:
            st.markdown('<hr class="recommendation-divider">', unsafe_allow_html=True)
    return None


def _selected_station_panel(
    station: dict[str, Any],
    mode: str,
    horizon: int,
) -> bool:
    noun = "bikes" if mode == "pickup" else "docks"
    st.markdown("#### Selected station")
    with st.container(border=True):
        title, action = st.columns((4, 1))
        title.markdown(f"**{escape(str(station.get('name') or 'Unnamed station'))}**")
        deselect = action.button(
            "Deselect",
            key=f"deselect_station_{station['station_id']}",
            width="stretch",
        )
        metrics = st.columns(3)
        metrics[0].metric("Bikes now", station.get("bikes_available", "—"))
        metrics[1].metric("Docks now", station.get("docks_available", "—"))
        metrics[2].metric(f"{noun.title()} +{horizon} min", station["display_inventory_text"])
        st.caption(
            f"{station['estimate_source_label']} · Freshness: {station['freshness_label']} · "
            f"Station ID: {station['station_id']}"
        )
    return deselect


def _station_explorer(
    stations: list[dict[str, Any]],
    api_base_url: str,
    mode: str,
    horizon: int,
    *,
    selected_station_id: str | None,
) -> None:
    st.markdown("### Station details")
    sorted_stations = sorted(
        stations,
        key=lambda item: (item.get("name") or "", item["station_id"]),
    )
    station_by_label = {
        f"{item.get('name') or 'Unnamed station'} · {item['station_id']}": item
        for item in sorted_stations
    }
    selected_label = next(
        (
            label
            for label, station in station_by_label.items()
            if str(station["station_id"]) == selected_station_id
        ),
        None,
    )
    if (
        selected_label is not None
        and st.session_state.get("station_explorer_synced_id") != selected_station_id
    ):
        st.session_state["station_explorer_label"] = selected_label
        st.session_state["station_explorer_synced_id"] = selected_station_id
    st.caption("Follows the selected map station; use the dropdown to inspect any other station.")
    label = st.selectbox(
        "Inspect a station",
        tuple(station_by_label),
        key="station_explorer_label",
    )
    station = station_by_label[label]
    forecast = station.get("forecast")
    columns = st.columns(5)
    columns[0].metric("Observed bikes", _metric_value(station.get("bikes_available")))
    columns[1].metric("Observed docks", _metric_value(station.get("docks_available")))
    predicted_field = (
        "predicted_bikes_available" if mode == "pickup" else "predicted_docks_available"
    )
    columns[2].metric(
        f"Predicted +{horizon} min",
        _metric_value(forecast.get(predicted_field) if forecast else None),
    )
    columns[3].metric("Estimate", _source_badge(station["estimate_source"]))
    columns[4].metric("Freshness", station["freshness_label"])
    st.caption(
        f"Observed source time: {_format_timestamp(station.get('source_status_updated_at'))} · "
        f"Operational state: {station.get('operational_state') or 'unknown'}"
    )
    if forecast:
        st.caption(
            f"Forecast generated {_format_timestamp(forecast.get('generated_at'))} · "
            f"model version {forecast.get('model_version')} · stale={forecast.get('is_stale')}"
        )
    else:
        st.info("No stored forecast exists at this horizon; only the observed value is shown.")

    with st.expander("Recent genuine observation events"):
        try:
            history = load_observations(api_base_url, str(station["station_id"]))
        except DashboardAPIError as error:
            st.error(str(error))
        else:
            items = history.get("items", [])
            if not items:
                st.info("No historical observation events are stored for this station.")
            else:
                st.dataframe(
                    [
                        {
                            "Observed at": row["observed_at"],
                            "Bikes": row["bikes_available"],
                            "Docks": row["docks_available"],
                            "Status": row["operational_state"],
                            "Coverage": row["interval_coverage"],
                        }
                        for row in items
                    ],
                    width="stretch",
                    hide_index=True,
                )


def _source_badge(source: str) -> str:
    return {
        "xgboost": "XGBoost",
        "persistence_baseline": "Baseline",
        "observed": "Observed only",
    }.get(source, source.replace("_", " ").title())


def _metric_value(value: object) -> str:
    if value is None:
        return "—"
    if isinstance(value, (int, float)):
        return f"{float(value):.1f}"
    return str(value)


def _duration(value: object) -> str:
    if value is None:
        return "unavailable"
    try:
        seconds = max(0, int(float(value)))
    except (TypeError, ValueError):
        return str(value)
    if seconds >= 86_400:
        return f"{seconds / 86_400:.1f} d"
    if seconds >= 3_600:
        return f"{seconds / 3_600:.1f} h"
    if seconds >= 60:
        return f"{seconds / 60:.1f} min"
    return f"{seconds} s"


def _milliseconds(value: object) -> str:
    if value is None:
        return "unavailable"
    try:
        return f"{float(value):.1f} ms"
    except (TypeError, ValueError):
        return str(value)


def _format_timestamp(value: object) -> str:
    if not isinstance(value, str) or not value:
        return "unavailable"
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        return parsed.strftime("%Y-%m-%d %H:%M UTC")
    except ValueError:
        return value


def _inject_styles() -> None:
    st.markdown(
        """
        <style>
        .stApp { background:#f7f8fa; color:#172033; }
        .block-container { max-width:1440px; padding-top:1.25rem; }
        section[data-testid="stSidebar"] { background:#ffffff; border-right:1px solid #e2e7ed; }
        .page-header { padding:.35rem 0 1.2rem; margin-bottom:1rem;
                       border-bottom:1px solid #dfe4ea; }
        .page-header h1 { margin:.2rem 0 .25rem; font-size:2rem; line-height:1.15;
                          color:#172033; letter-spacing:-.025em; }
        .page-header p { margin:0; color:#637083; font-size:.98rem; }
        .product-name { font-size:.72rem; letter-spacing:.12em; font-weight:700;
                        color:#087f6f; text-transform:uppercase; }
        .developer-header .product-name { color:#475569; }
        [data-testid="stMetric"] { background:#ffffff; border:1px solid #e0e5eb;
                                  padding:.8rem .95rem; border-radius:8px;
                                  box-shadow:none; }
        [data-testid="stMetricLabel"] { color:#687588; }
        [data-testid="stVerticalBlockBorderWrapper"] { border-color:#e0e5eb; border-radius:9px; }
        [data-testid="stIFrame"] { border-radius:10px; overflow:hidden; border:1px solid #dfe4ea; }
        .stButton > button { border-radius:7px; font-weight:600; box-shadow:none; }
        .legend { display:flex; flex-wrap:wrap; gap:.7rem 1.2rem; padding:.65rem 0 1rem;
                  color:#425466; font-size:.83rem; }
        .legend span { display:flex; align-items:center; gap:.35rem; }
        .legend i { width:11px; height:11px; display:inline-block; border-radius:50%; }
        .recommendation-summary { display:flex; justify-content:space-between; gap:.75rem;
                                  margin:.2rem .15rem .25rem; color:#334155; font-size:.82rem; }
        .recommendation-summary span { color:#64748b; text-align:right; }
        .recommendation-divider { border:0; border-top:1px solid #d7dde5;
                                  margin:.8rem .1rem .75rem; }
        </style>
        """,
        unsafe_allow_html=True,
    )


if __name__ == "__main__":
    render()
