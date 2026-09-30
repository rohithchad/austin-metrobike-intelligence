"""Main consumer-facing Austin MetroBike Streamlit application."""

from __future__ import annotations

import os
from datetime import datetime
from html import escape
from typing import Any

import pydeck as pdk
import streamlit as st

from metrobike_intelligence.dashboard.client import DashboardAPI, DashboardAPIError
from metrobike_intelligence.dashboard.view_models import (
    build_map_stations,
    recommendation_status_message,
)

UT_AUSTIN = (30.2849, -97.7341)
START_LOCATIONS = {
    "UT Tower": (30.2862, -97.7394),
    "Speedway & 21st": (30.2839, -97.7363),
    "West Campus": (30.2860, -97.7460),
    "Downtown / Congress": (30.2672, -97.7431),
    "Custom coordinates": None,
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


def render() -> None:
    api_base_url = os.getenv("API_BASE_URL", "http://localhost:8000")
    _inject_styles()
    _header()

    with st.sidebar:
        st.markdown("### Plan your ride")
        mode_label = st.radio(
            "What do you need?",
            ("Pick up a bike", "Return a bike"),
            horizontal=True,
        )
        mode = "pickup" if mode_label.startswith("Pick") else "return"
        location_name = st.selectbox("Starting location", tuple(START_LOCATIONS))
        selected_location = START_LOCATIONS[location_name]
        if selected_location is None:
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
        else:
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
            recommendations = load_recommendations(api_base_url, latitude, longitude, mode)
    except DashboardAPIError as error:
        st.error(str(error), icon="🚧")
        st.info(
            "The dashboard never substitutes sample stations or predictions. Start the API "
            "service and retry."
        )
        st.stop()

    _health_strip(health, len(stations), len(forecasts))
    map_stations = build_map_stations(stations, forecasts, mode=mode, horizon_minutes=horizon)
    if not map_stations:
        st.warning("No stations with genuine coordinates are available from the API.")
        st.stop()

    map_column, recommendation_column = st.columns((1.65, 1), gap="large")
    with map_column:
        _map(map_stations, latitude, longitude, mode, horizon)
        _legend(mode)
    with recommendation_column:
        _recommendations(recommendations, mode)

    st.divider()
    _station_explorer(map_stations, api_base_url, mode, horizon)


def _header() -> None:
    st.markdown(
        """
        <div class="hero">
          <div class="eyebrow">AUSTIN METROBIKE INTELLIGENCE</div>
          <h1>Find a bike now. Find a dock when you arrive.</h1>
          <p>Observed GBFS inventory, honest forecast lineage, and walking-aware
          station ranking.</p>
        </div>
        """,
        unsafe_allow_html=True,
    )


def _health_strip(health: dict[str, Any], station_count: int, forecast_count: int) -> None:
    latest = _format_timestamp(health.get("latest_source_observation_at"))
    freshness = str(health.get("data_freshness", "unavailable"))
    columns = st.columns(4)
    columns[0].metric("Stations", station_count)
    columns[1].metric("Forecast rows", forecast_count)
    columns[2].metric("PostgreSQL", str(health.get("database", "unknown")).upper())
    columns[3].metric("Source freshness", freshness.upper(), help=f"Latest source: {latest}")
    if freshness == "stale":
        st.warning(
            f"PostgreSQL station inventory is stale (latest source {latest}). "
            "Markers remain visible for context, but recommendations are suppressed."
        )


def _map(
    stations: list[dict[str, Any]],
    latitude: float,
    longitude: float,
    mode: str,
    horizon: int,
) -> None:
    st.markdown(f"### Station map · {mode.title()} · +{horizon} min")
    station_layer = pdk.Layer(
        "ScatterplotLayer",
        data=stations,
        get_position="[longitude, latitude]",
        get_fill_color="color",
        get_radius="radius",
        radius_min_pixels=7,
        radius_max_pixels=15,
        pickable=True,
        stroked=True,
        get_line_color=[255, 255, 255, 220],
        line_width_min_pixels=2,
    )
    origin_layer = pdk.Layer(
        "ScatterplotLayer",
        data=[{"latitude": latitude, "longitude": longitude}],
        get_position="[longitude, latitude]",
        get_fill_color=[37, 99, 235, 255],
        get_radius=125,
        radius_min_pixels=9,
        radius_max_pixels=16,
        stroked=True,
        get_line_color=[255, 255, 255, 255],
        line_width_min_pixels=3,
    )
    tooltip = {
        "html": (
            "<b>{name}</b><br/>"
            "{display_inventory_text}<br/>"
            "{estimate_source_label}<br/>"
            "Observed: {bikes_available} bikes · {docks_available} docks<br/>"
            "Freshness: {freshness_label}"
        ),
        "style": {"backgroundColor": "#10243e", "color": "white"},
    }
    deck = pdk.Deck(
        layers=[station_layer, origin_layer],
        initial_view_state=pdk.ViewState(
            latitude=UT_AUSTIN[0],
            longitude=UT_AUSTIN[1],
            zoom=12.6,
            pitch=0,
        ),
        map_style="https://basemaps.cartocdn.com/gl/positron-gl-style/style.json",
        tooltip=tooltip,
    )
    st.pydeck_chart(deck, width="stretch", height=570)


def _legend(mode: str) -> None:
    noun = "bikes" if mode == "pickup" else "docks"
    st.markdown(
        f"""
        <div class="legend">
          <span><i style="background:#10b981"></i>4+ {noun}</span>
          <span><i style="background:#f59e0b"></i>2–3 {noun}</span>
          <span><i style="background:#ef4444"></i>0–1 {noun}</span>
          <span><i style="background:#64748b"></i>stale / unavailable / closed</span>
          <span><i style="background:#2563eb"></i>your start</span>
        </div>
        """,
        unsafe_allow_html=True,
    )


def _recommendations(payload: dict[str, Any], mode: str) -> None:
    st.markdown("### Best at your arrival")
    level, message = recommendation_status_message(payload)
    if level == "success":
        st.success(message)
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
        return
    noun = "bikes" if mode == "pickup" else "docks"
    for item in recommendations[:3]:
        source = _source_badge(str(item.get("forecast_source")))
        station_name = escape(str(item["name"]))
        st.markdown(
            f"""
            <div class="recommendation-card">
              <div class="rank">#{item["rank"]}</div>
              <div>
                <h4>{station_name}</h4>
                <div class="recommendation-main">
                  {item["distance_meters"]} m · ~{item["estimated_walk_minutes"]} min walk
                </div>
                <div>{item["predicted_inventory_at_arrival"]:.1f} {noun} at arrival ·
                risk {item["risk"]:.0%}</div>
                <div class="source-badge">{source}</div>
              </div>
            </div>
            """,
            unsafe_allow_html=True,
        )
        with st.expander("Why this rank"):
            for explanation in item.get("explanations", []):
                st.write(f"• {explanation}")


def _station_explorer(
    stations: list[dict[str, Any]],
    api_base_url: str,
    mode: str,
    horizon: int,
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
    label = st.selectbox("Inspect a station", tuple(station_by_label))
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
        .stApp { background: linear-gradient(180deg, #f6f8fb 0%, #edf4f3 100%); }
        .block-container { max-width: 1440px; padding-top: 1.4rem; }
        .hero { background: linear-gradient(120deg,#0b2239,#0f766e); color:white;
                padding:2rem 2.3rem; border-radius:22px; margin-bottom:1rem;
                box-shadow:0 18px 45px rgba(15,35,55,.18); }
        .hero h1 { margin:.25rem 0 .4rem; font-size:2.45rem; line-height:1.08; color:white; }
        .hero p { margin:0; color:#d9f5ef; font-size:1.03rem; }
        .eyebrow { font-size:.72rem; letter-spacing:.18em; font-weight:800; color:#5eead4; }
        [data-testid="stMetric"] { background:white; border:1px solid #dce7e5;
                                  padding:.85rem 1rem; border-radius:14px; }
        .legend { display:flex; flex-wrap:wrap; gap:.7rem 1.2rem; padding:.65rem 0 1rem;
                  color:#425466; font-size:.83rem; }
        .legend span { display:flex; align-items:center; gap:.35rem; }
        .legend i { width:11px; height:11px; display:inline-block; border-radius:50%; }
        .recommendation-card { display:grid; grid-template-columns:42px 1fr; gap:.75rem;
                               background:white; border:1px solid #dce7e5; border-radius:16px;
                               padding:1rem; margin:.65rem 0;
                               box-shadow:0 6px 20px rgba(15,35,55,.06); }
        .recommendation-card h4 { margin:0 0 .25rem; color:#10243e; }
        .rank { width:36px; height:36px; border-radius:12px; background:#ccfbf1; color:#0f766e;
                font-weight:800; display:flex; align-items:center; justify-content:center; }
        .recommendation-main { font-weight:700; color:#1f4d4a; }
        .source-badge { display:inline-block; margin-top:.45rem; padding:.2rem .5rem;
                        border-radius:99px; background:#e2e8f0; color:#334155; font-size:.75rem; }
        </style>
        """,
        unsafe_allow_html=True,
    )


if __name__ == "__main__":
    render()
