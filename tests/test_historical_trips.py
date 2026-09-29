import json
import os
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

import httpx
import pytest
from psycopg import sql

from metrobike_intelligence.storage.postgres import connect, run_migrations
from metrobike_intelligence.storage.trips import (
    AustinTripClient,
    Rejection,
    SourceMetadata,
    StationMatcher,
    Trip,
    ingest,
    normalize_trip,
)

FIXTURE = Path(__file__).parent / "fixtures" / "austin_metrobike_trips_sample.json"


def rows():
    return json.loads(FIXTURE.read_text())


def test_normalizes_actual_schema_from_austin_local_time() -> None:
    trip = normalize_trip(rows()[0])
    assert isinstance(trip, Trip)
    assert trip.source_trip_id == "29710677"
    assert trip.started_at == datetime(2023, 5, 24, 23, 32, 11, tzinfo=UTC)
    assert trip.duration_seconds == 180
    assert trip.ended_at == datetime(2023, 5, 24, 23, 35, 11, tzinfo=UTC)
    assert trip.checkout_kiosk_id == trip.return_kiosk_id == "2552"
    # The genuine record demonstrates why ID and historical names are both retained.
    assert trip.checkout_kiosk_name != trip.return_kiosk_name


def test_rejects_bad_timestamp_duration_and_calendar_mismatch() -> None:
    rejection = normalize_trip(rows()[1])
    assert isinstance(rejection, Rejection)
    assert {"invalid_checkout_datetime", "invalid_trip_duration"} <= set(rejection.codes)
    mismatch = normalize_trip(dict(rows()[0], month="6"))
    assert isinstance(mismatch, Rejection)
    assert "month_mismatch" in mismatch.codes


def test_client_uses_numeric_keyset_pagination_and_metadata() -> None:
    requests = []

    def handler(request):
        requests.append(request)
        if request.url.path.startswith("/api/views"):
            return httpx.Response(200, json={"rowsUpdatedAt": 1788539478})
        if request.url.params.get("$select") == "count(*) as rows":
            return httpx.Response(200, json=[{"rows": "2916660"}])
        return httpx.Response(200, json=[rows()[0]])

    with httpx.Client(transport=httpx.MockTransport(handler)) as http:
        client = AustinTripClient(http)
        assert client.metadata().row_count == 2_916_660
        assert client.fetch_after(123, 50)[0]["trip_id"] == "29710677"
    assert requests[-1].url.params["$where"] == "trip_id > 123"
    assert requests[-1].url.params["$order"] == "trip_id ASC"
    assert requests[-1].url.params["$limit"] == "50"


@pytest.fixture
def database():
    url = os.getenv("POSTGRES_TEST_URL")
    if not url:
        pytest.skip("POSTGRES_TEST_URL required")
    schema = "test_trips_" + uuid4().hex
    with connect(url) as connection:
        connection.autocommit = True
        connection.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
        connection.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(schema)))
        try:
            run_migrations(connection)
            yield connection
        finally:
            connection.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))


class FakeClient:
    def __init__(self, source_rows):
        self.rows = source_rows

    def metadata(self):
        return SourceMetadata(datetime(2026, 9, 4, tzinfo=UTC), len(self.rows))

    def fetch_after(self, trip_id, limit):
        return [row for row in self.rows if int(row["trip_id"]) > trip_id][:limit]


@pytest.mark.integration
def test_incremental_upsert_matching_rejection_and_replay(database) -> None:
    database.execute("INSERT INTO stations (station_id,name) VALUES ('2552','Current name')")
    database.execute("INSERT INTO stations (station_id,name) VALUES ('9','Unique Name')")
    valid = rows()[0]
    second = dict(
        valid,
        trip_id="29710678",
        checkout_kiosk_id="old-9",
        checkout_kiosk="Unique Name",
        return_kiosk_id="unknown",
        return_kiosk="Retired Name",
    )
    invalid = dict(valid, trip_id="29710679", trip_duration_minutes="-2")
    client = FakeClient([valid, second, invalid])

    first = ingest(client, database, batch_size=1, max_records=1)
    assert first.read == first.accepted == 1
    assert first.match_counts == {"id_exact": 2, "name_exact": 0, "unmatched": 0}
    second_result = ingest(client, database, batch_size=2)
    assert (second_result.read, second_result.accepted, second_result.rejected) == (2, 1, 1)
    trip = database.execute(
        "SELECT start_station_id,end_station_id,start_station_match,end_station_match "
        "FROM historical_trips WHERE source_trip_id='29710678'"
    ).fetchone()
    assert trip == ("9", None, "name_exact", "unmatched")
    assert database.execute("SELECT count(*) FROM historical_trip_rejections").fetchone()[0] == 1

    replay = ingest(client, database, batch_size=10, start_after=0)
    assert replay.read == 3
    assert database.execute("SELECT count(*) FROM historical_trips").fetchone()[0] == 2
    assert database.execute("SELECT count(*) FROM historical_trip_rejections").fetchone()[0] == 1
    assert (
        database.execute("SELECT last_trip_id FROM historical_trip_ingestion_state").fetchone()[0]
        == 29710679
    )


@pytest.mark.integration
def test_station_matcher_does_not_guess_ambiguous_or_fuzzy_names(database) -> None:
    database.execute(
        "INSERT INTO stations (station_id,name) VALUES ('1','Same Name'),('2','Same Name'),"
        "('3','Congress @ 3rd')"
    )
    matcher = StationMatcher(database)
    assert matcher.match("1", "renamed") == ("1", "id_exact")
    assert matcher.match("legacy", "Same Name") == (None, "unmatched")
    assert matcher.match("legacy", "Congress and 3rd") == (None, "unmatched")
