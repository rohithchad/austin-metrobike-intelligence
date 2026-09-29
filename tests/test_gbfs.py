"""Fixtures are reduced examples captured from Austin's live GBFS 3.0 schema on 2026-09-29."""

import json
from collections.abc import Callable
from pathlib import Path

import httpx
import pytest

from metrobike_intelligence.collector.gbfs import (
    AustinGBFSClient,
    GBFSHTTPError,
    GBFSSchemaError,
)

FIXTURES = Path(__file__).parent / "fixtures"


def fixture(name: str) -> dict[str, object]:
    return json.loads((FIXTURES / name).read_text())


def mock_client(handler: Callable[[httpx.Request], httpx.Response]) -> httpx.Client:
    return httpx.Client(transport=httpx.MockTransport(handler))


def test_fetch_snapshot_normalizes_live_gbfs_v3_shape() -> None:
    discovery = fixture("gbfs_v3_discovery.json")
    information = fixture("gbfs_v3_station_information.json")
    status = fixture("gbfs_v3_station_status.json")

    def handler(request: httpx.Request) -> httpx.Response:
        payloads = {
            "https://example.test/discovery": discovery,
            "https://example.test/station_information": information,
            "https://example.test/station_status": status,
        }
        return httpx.Response(200, json=payloads[str(request.url)])

    with AustinGBFSClient("https://example.test/discovery", client=mock_client(handler)) as client:
        snapshot = client.fetch_snapshot()

    metadata = snapshot.metadata[0]
    station_status = snapshot.statuses[0]
    assert snapshot.poll_after_seconds == 30
    assert metadata.display_name == "E 10th/Red River"
    assert metadata.vehicle_docks_capacity[0].vehicle_type_ids == ("ASTRO", "FIT")
    assert station_status.vehicles_available == 3
    assert station_status.last_reported.isoformat() == "2026-09-29T08:27:11.535000+00:00"
    assert station_status.vehicle_types_available[1].vehicle_type_id == "EFIT"


def test_retries_transient_http_failures_with_exponential_backoff() -> None:
    attempts = 0
    pauses: list[float] = []

    def handler(_: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        return httpx.Response(503, json={"error": "temporary"})

    client = AustinGBFSClient(
        client=mock_client(handler), max_attempts=3, backoff_seconds=0.25, sleeper=pauses.append
    )

    with pytest.raises(GBFSHTTPError, match="after 3 attempts"):
        client.fetch_snapshot()

    assert attempts == 3
    assert pauses == [0.25, 0.5]


def test_rejects_discovery_without_required_station_feed() -> None:
    discovery = fixture("gbfs_v3_discovery.json")
    discovery["data"] = {"feeds": [{"name": "station_information", "url": "https://example.test/info"}]}

    client = AustinGBFSClient(
        "https://example.test/discovery",
        client=mock_client(lambda _: httpx.Response(200, json=discovery)),
    )

    with pytest.raises(GBFSSchemaError, match="station_status"):
        client.fetch_snapshot()
