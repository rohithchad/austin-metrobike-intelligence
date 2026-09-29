"""Incremental ingestion for the official Austin MetroBike Trips Socrata dataset."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import time
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal, InvalidOperation
from typing import Any
from uuid import uuid4
from zoneinfo import ZoneInfo

import httpx
from psycopg.types.json import Jsonb

from metrobike_intelligence.storage.postgres import connect, run_migrations

DATASET_ID = "tyfh-5r8s"
METADATA_URL = f"https://data.austintexas.gov/api/views/{DATASET_ID}"
RESOURCE_URL = f"https://data.austintexas.gov/resource/{DATASET_ID}.json"
AUSTIN_TIME = ZoneInfo("America/Chicago")


class TripSourceError(RuntimeError):
    """The official trip source could not be retrieved or interpreted."""


@dataclass(frozen=True)
class SourceMetadata:
    rows_updated_at: datetime
    row_count: int


@dataclass(frozen=True)
class Trip:
    source_trip_id: str
    started_at: datetime
    ended_at: datetime
    duration_seconds: int
    membership_type: str | None
    bicycle_id: str | None
    bike_type: str | None
    checkout_kiosk_id: str | None
    checkout_kiosk_name: str | None
    return_kiosk_id: str | None
    return_kiosk_name: str | None
    raw: dict[str, Any]


@dataclass(frozen=True)
class Rejection:
    source_trip_id: str | None
    codes: tuple[str, ...]
    details: str
    raw: dict[str, Any]


@dataclass(frozen=True)
class IngestionResult:
    read: int
    accepted: int
    rejected: int
    inserted_or_updated: int
    last_trip_id: int
    match_counts: dict[str, int]


class AustinTripClient:
    """Retrying keyset-paginated client for the official Socrata resource API."""

    def __init__(self, client: httpx.Client | None = None, retries: int = 3) -> None:
        headers = {"User-Agent": "austin-metrobike-intelligence/0.1"}
        if token := os.getenv("SOCRATA_APP_TOKEN"):
            headers["X-App-Token"] = token
        self._owns_client = client is None
        self.client = client or httpx.Client(timeout=httpx.Timeout(30), headers=headers)
        self.retries = retries

    def close(self) -> None:
        if self._owns_client:
            self.client.close()

    def __enter__(self) -> AustinTripClient:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def metadata(self) -> SourceMetadata:
        payload = self._get(METADATA_URL)
        try:
            updated = datetime.fromtimestamp(int(payload["rowsUpdatedAt"]), tz=UTC)
        except (KeyError, TypeError, ValueError) as error:
            raise TripSourceError("Dataset metadata lacks a valid rowsUpdatedAt") from error
        count_payload = self._get(RESOURCE_URL, {"$select": "count(*) as rows"})
        try:
            count = int(count_payload[0]["rows"])
        except (IndexError, KeyError, TypeError, ValueError) as error:
            raise TripSourceError("Dataset count response is invalid") from error
        return SourceMetadata(updated, count)

    def fetch_after(self, trip_id: int, limit: int) -> list[dict[str, Any]]:
        payload = self._get(
            RESOURCE_URL,
            {
                "$select": "*",
                "$where": f"trip_id > {trip_id}",
                "$order": "trip_id ASC",
                "$limit": str(limit),
            },
        )
        if not isinstance(payload, list) or not all(isinstance(row, dict) for row in payload):
            raise TripSourceError("Trip response is not a list of objects")
        return payload

    def _get(self, url: str, params: dict[str, str] | None = None) -> Any:
        last_error: Exception | None = None
        for attempt in range(self.retries):
            try:
                response = self.client.get(url, params=params)
                response.raise_for_status()
                return response.json()
            except (httpx.HTTPError, ValueError) as error:
                last_error = error
                if attempt + 1 < self.retries:
                    time.sleep(2**attempt)
        raise TripSourceError(
            f"Official Austin dataset request failed: {last_error}"
        ) from last_error


def normalize_trip(raw: dict[str, Any]) -> Trip | Rejection:
    """Normalize Socrata's timezone-less Austin local timestamp and validate semantics."""
    codes: list[str] = []
    source_id = clean(raw.get("trip_id"))
    if source_id is None or not source_id.isdigit() or int(source_id) <= 0:
        codes.append("invalid_trip_id")
    started_at: datetime | None = None
    try:
        value = datetime.fromisoformat(str(raw["checkout_datetime"]))
        if value.tzinfo is not None:
            codes.append("unexpected_timestamp_timezone")
        else:
            started_at = value.replace(tzinfo=AUSTIN_TIME).astimezone(UTC)
    except (KeyError, TypeError, ValueError):
        codes.append("invalid_checkout_datetime")
    duration_seconds: int | None = None
    try:
        seconds = Decimal(str(raw["trip_duration_minutes"])) * 60
        if seconds < 0 or seconds != seconds.to_integral_value():
            codes.append("invalid_trip_duration")
        else:
            duration_seconds = int(seconds)
    except (KeyError, InvalidOperation, TypeError, ValueError):
        codes.append("invalid_trip_duration")
    if started_at is not None:
        try:
            if "year" in raw and int(raw["year"]) != started_at.astimezone(AUSTIN_TIME).year:
                codes.append("year_mismatch")
            if "month" in raw and int(raw["month"]) != started_at.astimezone(AUSTIN_TIME).month:
                codes.append("month_mismatch")
        except (TypeError, ValueError):
            codes.append("invalid_calendar_fields")
    if codes or started_at is None or duration_seconds is None or source_id is None:
        return Rejection(source_id, tuple(dict.fromkeys(codes)), "; ".join(codes), raw)
    return Trip(
        source_trip_id=source_id,
        started_at=started_at,
        ended_at=started_at + timedelta(seconds=duration_seconds),
        duration_seconds=duration_seconds,
        membership_type=clean(raw.get("membership_type")),
        bicycle_id=clean(raw.get("bicycle_id")),
        bike_type=clean(raw.get("bike_type")),
        checkout_kiosk_id=clean(raw.get("checkout_kiosk_id")),
        checkout_kiosk_name=clean(raw.get("checkout_kiosk")),
        return_kiosk_id=clean(raw.get("return_kiosk_id")),
        return_kiosk_name=clean(raw.get("return_kiosk")),
        raw=raw,
    )


def clean(value: object) -> str | None:
    if value is None:
        return None
    normalized = str(value).strip()
    return normalized or None


def normalized_name(value: str | None) -> str | None:
    return " ".join(value.casefold().split()) if value else None


class StationMatcher:
    """Conservatively match old kiosks without inventing station identity."""

    def __init__(self, connection) -> None:
        rows = connection.execute("SELECT station_id, name FROM stations").fetchall()
        self.ids = {row[0] for row in rows}
        names: dict[str, list[str]] = {}
        for station_id, name in rows:
            if key := normalized_name(name):
                names.setdefault(key, []).append(station_id)
        self.names = {key: values[0] for key, values in names.items() if len(values) == 1}

    def match(self, source_id: str | None, source_name: str | None) -> tuple[str | None, str]:
        if source_id in self.ids:
            return source_id, "id_exact"
        if (key := normalized_name(source_name)) and key in self.names:
            return self.names[key], "name_exact"
        return None, "unmatched"


def ingest(
    client: AustinTripClient,
    connection,
    *,
    batch_size: int = 1000,
    max_records: int | None = None,
    start_after: int | None = None,
) -> IngestionResult:
    metadata = client.metadata()
    run_id = uuid4()
    state = connection.execute(
        "SELECT last_trip_id FROM historical_trip_ingestion_state WHERE source_dataset_id = %s",
        (DATASET_ID,),
    ).fetchone()
    cursor = start_after if start_after is not None else (int(state[0]) if state else 0)
    matcher = StationMatcher(connection)
    totals = {"read": 0, "accepted": 0, "rejected": 0, "written": 0}
    match_counts = {"id_exact": 0, "name_exact": 0, "unmatched": 0}
    connection.execute(
        "INSERT INTO pipeline_runs (id,pipeline_name,stage,status,details) VALUES (%s,%s,%s,%s,%s)",
        (
            run_id,
            "historical_trips",
            "ingest",
            "running",
            Jsonb(
                {
                    "dataset": DATASET_ID,
                    "source_row_count": metadata.row_count,
                    "source_rows_updated_at": metadata.rows_updated_at.isoformat(),
                }
            ),
        ),
    )
    connection.commit()
    try:
        while max_records is None or totals["read"] < max_records:
            request_limit = batch_size
            if max_records is not None:
                request_limit = min(request_limit, max_records - totals["read"])
            rows = client.fetch_after(cursor, request_limit)
            if not rows:
                break
            previous_cursor = cursor
            batch_accepted = 0
            batch_rejected = 0
            with connection.transaction():
                for raw in rows:
                    parsed = normalize_trip(raw)
                    raw_id = clean(raw.get("trip_id"))
                    if raw_id and raw_id.isdigit():
                        cursor = max(cursor, int(raw_id))
                    totals["read"] += 1
                    if isinstance(parsed, Rejection):
                        persist_rejection(connection, parsed, metadata.rows_updated_at)
                        totals["rejected"] += 1
                        batch_rejected += 1
                        continue
                    start_station, start_match = matcher.match(
                        parsed.checkout_kiosk_id, parsed.checkout_kiosk_name
                    )
                    end_station, end_match = matcher.match(
                        parsed.return_kiosk_id, parsed.return_kiosk_name
                    )
                    match_counts[start_match] += 1
                    match_counts[end_match] += 1
                    persist_trip(
                        connection,
                        parsed,
                        metadata.rows_updated_at,
                        start_station,
                        start_match,
                        end_station,
                        end_match,
                    )
                    totals["accepted"] += 1
                    totals["written"] += 1
                    batch_accepted += 1
                if cursor <= previous_cursor:
                    raise TripSourceError("Trip page did not advance the numeric trip-ID cursor")
                connection.execute(
                    """
                    INSERT INTO historical_trip_ingestion_state (
                        source_dataset_id,last_trip_id,source_rows_updated_at,
                        records_accepted,records_rejected
                    ) VALUES (%s,%s,%s,%s,%s)
                    ON CONFLICT (source_dataset_id) DO UPDATE SET
                        last_trip_id=GREATEST(historical_trip_ingestion_state.last_trip_id,
                                             EXCLUDED.last_trip_id),
                        source_rows_updated_at=EXCLUDED.source_rows_updated_at,
                        last_success_at=now(),
                        records_accepted=historical_trip_ingestion_state.records_accepted
                            + EXCLUDED.records_accepted,
                        records_rejected=historical_trip_ingestion_state.records_rejected
                            + EXCLUDED.records_rejected
                    """,
                    (
                        DATASET_ID,
                        cursor,
                        metadata.rows_updated_at,
                        batch_accepted,
                        batch_rejected,
                    ),
                )
            if len(rows) < request_limit:
                break
        connection.execute(
            """UPDATE pipeline_runs SET status='succeeded',finished_at=now(),records_read=%s,
               records_written=%s,details=%s WHERE id=%s""",
            (
                totals["read"],
                totals["written"],
                Jsonb(
                    {
                        "dataset": DATASET_ID,
                        "source_row_count": metadata.row_count,
                        "source_rows_updated_at": metadata.rows_updated_at.isoformat(),
                        "last_trip_id": cursor,
                        "match_counts": match_counts,
                        "rejected": totals["rejected"],
                    }
                ),
                run_id,
            ),
        )
        connection.commit()
        return IngestionResult(
            totals["read"],
            totals["accepted"],
            totals["rejected"],
            totals["written"],
            cursor,
            match_counts,
        )
    except Exception as error:
        connection.rollback()
        connection.execute(
            "UPDATE pipeline_runs SET status='failed',finished_at=now(),details=%s WHERE id=%s",
            (Jsonb({"error": str(error)[:1000]}), run_id),
        )
        connection.commit()
        raise


def persist_trip(connection, trip, updated, start_id, start_match, end_id, end_match) -> None:
    connection.execute(
        """
        INSERT INTO historical_trips (
            source_trip_id,started_at,ended_at,start_station_id,end_station_id,
            vehicle_type_id,duration_seconds,raw_trip,source_dataset_id,
            source_dataset_updated_at,membership_type,bicycle_id,bike_type,
            checkout_kiosk_id,checkout_kiosk_name,return_kiosk_id,return_kiosk_name,
            start_station_match,end_station_match
        ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
        ON CONFLICT (source_trip_id) DO UPDATE SET
            started_at=EXCLUDED.started_at,ended_at=EXCLUDED.ended_at,
            start_station_id=EXCLUDED.start_station_id,end_station_id=EXCLUDED.end_station_id,
            vehicle_type_id=EXCLUDED.vehicle_type_id,duration_seconds=EXCLUDED.duration_seconds,
            raw_trip=EXCLUDED.raw_trip,source_dataset_updated_at=EXCLUDED.source_dataset_updated_at,
            membership_type=EXCLUDED.membership_type,bicycle_id=EXCLUDED.bicycle_id,
            bike_type=EXCLUDED.bike_type,checkout_kiosk_id=EXCLUDED.checkout_kiosk_id,
            checkout_kiosk_name=EXCLUDED.checkout_kiosk_name,
            return_kiosk_id=EXCLUDED.return_kiosk_id,return_kiosk_name=EXCLUDED.return_kiosk_name,
            start_station_match=EXCLUDED.start_station_match,end_station_match=EXCLUDED.end_station_match,
            ingested_at=now()
        """,
        (
            trip.source_trip_id,
            trip.started_at,
            trip.ended_at,
            start_id,
            end_id,
            None,
            trip.duration_seconds,
            Jsonb(trip.raw),
            DATASET_ID,
            updated,
            trip.membership_type,
            trip.bicycle_id,
            trip.bike_type,
            trip.checkout_kiosk_id,
            trip.checkout_kiosk_name,
            trip.return_kiosk_id,
            trip.return_kiosk_name,
            start_match,
            end_match,
        ),
    )


def persist_rejection(connection, rejection: Rejection, updated: datetime) -> None:
    canonical = json.dumps(rejection.raw, sort_keys=True, separators=(",", ":"))
    digest = hashlib.sha256(canonical.encode()).hexdigest()
    connection.execute(
        """
        INSERT INTO historical_trip_rejections (
            source_dataset_id,source_trip_id,source_payload_hash,error_codes,error_details,
            raw_trip,source_dataset_updated_at
        ) VALUES (%s,%s,%s,%s,%s,%s,%s)
        ON CONFLICT (source_dataset_id,source_payload_hash) DO UPDATE SET
            error_codes=EXCLUDED.error_codes,error_details=EXCLUDED.error_details,
            source_dataset_updated_at=EXCLUDED.source_dataset_updated_at,ingested_at=now()
        """,
        (
            DATASET_ID,
            rejection.source_trip_id,
            digest,
            list(rejection.codes),
            rejection.details,
            Jsonb(rejection.raw),
            updated,
        ),
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--batch-size", type=int, default=1000)
    parser.add_argument("--max-records", type=int)
    parser.add_argument("--start-after", type=int)
    parser.add_argument("--database-url")
    args = parser.parse_args()
    if args.batch_size < 1 or args.batch_size > 50000:
        parser.error("--batch-size must be between 1 and 50000")
    if args.max_records is not None and args.max_records < 1:
        parser.error("--max-records must be positive")
    with AustinTripClient() as client, connect(args.database_url) as connection:
        run_migrations(connection)
        result = ingest(
            client,
            connection,
            batch_size=args.batch_size,
            max_records=args.max_records,
            start_after=args.start_after,
        )
    print(json.dumps(result.__dict__, sort_keys=True))


if __name__ == "__main__":
    main()
