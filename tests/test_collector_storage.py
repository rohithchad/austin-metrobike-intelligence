import json
from pathlib import Path

import httpx

from metrobike_intelligence.collector.gbfs import AustinGBFSClient
from metrobike_intelligence.collector.storage import SQLiteObservationStore

FIXTURES = Path(__file__).parent / "fixtures"


def _fixture(name: str) -> dict[str, object]:
    return json.loads((FIXTURES / name).read_text())


def _snapshot() -> object:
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
        first = store.persist(snapshot)  # type: ignore[arg-type]
        second = store.persist(snapshot)  # type: ignore[arg-type]

        assert first.raw_snapshots_inserted == 1
        assert first.observations_inserted == 1
        assert second.raw_snapshots_inserted == 0
        assert second.observations_inserted == 0
        assert store.raw_snapshot_count() == 1
        assert store.observation_count() == 1
