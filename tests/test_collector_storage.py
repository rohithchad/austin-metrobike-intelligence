import json
from datetime import UTC, datetime
from pathlib import Path

import httpx

from metrobike_intelligence.collector.gbfs import AustinGBFSClient, StationSnapshot
from metrobike_intelligence.collector.status import read_collector_status
from metrobike_intelligence.collector.storage import SQLiteObservationStore
from metrobike_intelligence.collector.validation import StationObservationValidator

FIXTURES = Path(__file__).parent / "fixtures"


def _fixture(name: str) -> dict[str, object]:
    return json.loads((FIXTURES / name).read_text())


def _snapshot() -> StationSnapshot:
    payloads = {
        "https://example.test/discovery": _fixture("gbfs_v3_discovery.json"),
        "https://example.test/station_information": _fixture("gbfs_v3_station_information.json"),
        "https://example.test/station_status": _fixture("gbfs_v3_station_status.json"),
    }
    client = AustinGBFSClient(
        "https://example.test/discovery",
        client=httpx.Client(
            transport=httpx.MockTransport(
                lambda request: httpx.Response(200, json=payloads[str(request.url)])
            )
        ),
    )
    return client.fetch_snapshot()


def test_persists_raw_and_normalized_observations_once(tmp_path: Path) -> None:
    snapshot = _snapshot()
    with SQLiteObservationStore(tmp_path / "observations.sqlite3") as store:
        validated = StationObservationValidator().validate(
            snapshot, datetime(2026, 9, 29, 8, 28, 30, tzinfo=UTC)
        )
        first = store.persist(snapshot, validated)
        second = store.persist(snapshot, validated)

        assert first.raw_snapshots_inserted == 1
        assert first.observations_inserted == 1
        assert second.raw_snapshots_inserted == 0
        assert second.observations_inserted == 0
        assert second.rejected_records == 1
        assert store.raw_snapshot_count() == 1
        assert store.observation_count() == 1
        assert store.pending_kafka_event_count() == 1
        assert store.quality_counts()["rejected_duplicate_observation"] == 1

    status = read_collector_status(
        tmp_path / "observations.sqlite3",
        now=datetime(2026, 9, 29, 8, 28, 30, tzinfo=UTC),
    )
    assert status.healthy
    assert status.integrity == "ok"
    assert status.source_snapshots == 1
    assert status.observations == 1
    assert status.stations == 1
    assert status.pending_kafka_events == 1
    assert status.failed_kafka_events == 0
    assert status.oldest_pending_kafka_at is not None


def test_compose_collector_is_persistent_restartable_and_health_checked() -> None:
    compose = (Path(__file__).parents[1] / "docker-compose.yml").read_text()
    assert 'profiles: ["collector"]' in compose
    assert "collector-data:/var/lib/metrobike" in compose
    assert "restart: unless-stopped" in compose
    assert "metrobike_intelligence.collector.status" in compose
