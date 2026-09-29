"""Versioned event contracts for MetroBike streaming."""

from __future__ import annotations

from datetime import datetime
from typing import Any
from uuid import NAMESPACE_URL, uuid5

from metrobike_intelligence.collector.gbfs import StationStatus

STATION_OBSERVATION_SCHEMA_VERSION = "1.0"
STATION_OBSERVATION_TOPIC = "metrobike.station-observations"


def station_observation_event_id(station_id: str, source_reported_at: datetime) -> str:
    """Create a stable identifier for one source station-time observation."""
    identity = f"austin-metrobike:station-observation:{station_id}:{source_reported_at.isoformat()}"
    return str(uuid5(NAMESPACE_URL, identity))


def build_station_observation_event(
    status: StationStatus,
    source_status_updated_at: datetime,
    ingested_at: datetime,
) -> dict[str, Any]:
    """Build the public v1 station-observation event payload."""
    return {
        "schema_version": STATION_OBSERVATION_SCHEMA_VERSION,
        "event_type": "station_observation",
        "event_id": station_observation_event_id(status.station_id, status.last_reported),
        "station_id": status.station_id,
        "source_reported_at": status.last_reported.isoformat(),
        "source_status_updated_at": source_status_updated_at.isoformat(),
        "ingested_at": ingested_at.isoformat(),
        "bikes_available": status.vehicles_available,
        "bikes_disabled": status.vehicles_disabled,
        "docks_available": status.docks_available,
        "docks_disabled": status.docks_disabled,
        "is_installed": status.is_installed,
        "is_renting": status.is_renting,
        "is_returning": status.is_returning,
    }
