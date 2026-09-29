from dataclasses import replace
from datetime import UTC, datetime, timedelta

from metrobike_intelligence.collector.service import StationAvailabilityCollector
from metrobike_intelligence.collector.storage import SQLiteObservationStore
from metrobike_intelligence.collector.validation import StationObservationValidator
from tests.test_collector_storage import _snapshot


def test_valid_snapshot_is_accepted() -> None:
    result = StationObservationValidator().validate(
        _snapshot(), datetime(2026, 9, 29, 8, 28, 30, tzinfo=UTC)
    )

    assert len(result.accepted_metadata) == 1
    assert len(result.accepted_statuses) == 1
    assert result.quality_counts == {
        "accepted_metadata": 1,
        "accepted_observations": 1,
        "rejected_records": 0,
    }


def test_invalid_inventory_capacity_and_flags_are_quarantined() -> None:
    snapshot = _snapshot()
    bad_status = replace(
        snapshot.statuses[0],
        vehicles_available=-1,
        docks_available=50,
        is_installed=False,
        is_renting=True,
    )
    result = StationObservationValidator().validate(
        replace(snapshot, statuses=(bad_status,)), datetime(2026, 9, 29, 8, 28, 30, tzinfo=UTC)
    )

    assert not result.accepted_statuses
    codes = {issue.code for issue in result.rejected_records[0].issues}
    assert {"negative_inventory", "capacity_inconsistency", "invalid_status_flags"} <= codes


def test_missing_identifier_and_duplicate_event_are_quarantined() -> None:
    snapshot = _snapshot()
    missing_id = replace(snapshot.statuses[0], station_id="")
    result = StationObservationValidator().validate(
        replace(snapshot, statuses=(snapshot.statuses[0], missing_id, snapshot.statuses[0])),
        datetime(2026, 9, 29, 8, 28, 30, tzinfo=UTC),
    )

    assert len(result.accepted_statuses) == 1
    assert result.quality_counts["rejected_missing_station_id"] == 1
    assert result.quality_counts["rejected_duplicate_observation"] == 1


def test_stale_feed_is_quarantined_using_published_ttl() -> None:
    snapshot = _snapshot()
    old_time = datetime(2026, 9, 29, 8, 0, tzinfo=UTC)
    stale_status = replace(snapshot.status, last_updated=old_time, ttl_seconds=30)
    stale_event = replace(snapshot.statuses[0], last_reported=old_time)
    result = StationObservationValidator().validate(
        replace(snapshot, status=stale_status, statuses=(stale_event,)),
        old_time + timedelta(seconds=31),
    )

    assert not result.accepted_statuses
    assert result.quality_counts["rejected_stale_source_data"] == 1


def test_collector_persists_good_records_when_bad_records_are_quarantined(tmp_path) -> None:
    snapshot = _snapshot()
    now = datetime.now(UTC)
    good_status = replace(snapshot.statuses[0], last_reported=now - timedelta(seconds=1))
    fresh_snapshot = replace(snapshot, status=replace(snapshot.status, last_updated=now))
    bad_status = replace(good_status, station_id="missing", vehicles_available=-1)
    mixed_snapshot = replace(fresh_snapshot, statuses=(good_status, bad_status))

    class StaticClient:
        def fetch_snapshot(self):
            return mixed_snapshot

    with SQLiteObservationStore(tmp_path / "observations.sqlite3") as store:
        collector = StationAvailabilityCollector(StaticClient(), store)
        assert collector.collect_once() == 30
        assert store.observation_count() == 1
        assert store.quality_counts()["rejected_records"] == 1
