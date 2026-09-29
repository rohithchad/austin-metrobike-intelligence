"""GBFS-semantic validation for station metadata and availability observations."""

from __future__ import annotations

from collections import Counter
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from metrobike_intelligence.collector.gbfs import StationMetadata, StationSnapshot, StationStatus


@dataclass(frozen=True)
class ValidationIssue:
    code: str
    detail: str


@dataclass(frozen=True)
class RejectedRecord:
    record_type: str
    station_id: str | None
    source_reported_at: datetime | None
    issues: tuple[ValidationIssue, ...]


@dataclass(frozen=True)
class ValidatedSnapshot:
    accepted_metadata: tuple[StationMetadata, ...]
    accepted_statuses: tuple[StationStatus, ...]
    rejected_records: tuple[RejectedRecord, ...]
    quality_counts: dict[str, int]


class StationObservationValidator:
    """Validate records only against GBFS fields and published source freshness."""

    def validate(
        self, snapshot: StationSnapshot, ingested_at: datetime | None = None
    ) -> ValidatedSnapshot:
        ingested = (ingested_at or datetime.now(UTC)).astimezone(UTC)
        rejected: list[RejectedRecord] = []
        accepted_metadata = []
        for metadata in snapshot.metadata:
            issues = self._metadata_issues(metadata)
            if issues:
                rejected.append(
                    RejectedRecord("station_metadata", metadata.station_id, None, issues)
                )
            else:
                accepted_metadata.append(metadata)

        known_capacities = {station.station_id: station.capacity for station in accepted_metadata}
        status_feed_stale = ingested - snapshot.status.last_updated > _ttl(
            snapshot.status.ttl_seconds
        )
        seen_status_keys: set[tuple[str, datetime]] = set()
        accepted_statuses = []
        for status in snapshot.statuses:
            issues = self._status_issues(status, known_capacities, snapshot.status.last_updated)
            status_key = (status.station_id, status.last_reported)
            if status_key in seen_status_keys:
                issues.append(
                    ValidationIssue(
                        "duplicate_observation", "Duplicate station/time event in feed."
                    )
                )
            seen_status_keys.add(status_key)
            if status_feed_stale:
                issues.append(
                    ValidationIssue(
                        "stale_source_data",
                        "station_status last_updated exceeds its published TTL at ingestion.",
                    )
                )
            if issues:
                rejected.append(
                    RejectedRecord(
                        "station_availability",
                        status.station_id,
                        status.last_reported,
                        tuple(issues),
                    )
                )
            else:
                accepted_statuses.append(status)

        counts = Counter(
            {
                "accepted_metadata": len(accepted_metadata),
                "accepted_observations": len(accepted_statuses),
            }
        )
        counts["rejected_records"] = len(rejected)
        for record in rejected:
            for issue in record.issues:
                counts[f"rejected_{issue.code}"] += 1
        return ValidatedSnapshot(
            tuple(accepted_metadata), tuple(accepted_statuses), tuple(rejected), dict(counts)
        )

    @staticmethod
    def _metadata_issues(metadata: StationMetadata) -> list[ValidationIssue]:
        issues = []
        if not metadata.station_id.strip():
            issues.append(ValidationIssue("missing_station_id", "station_id must be non-empty."))
        if not -90 <= metadata.latitude <= 90:
            issues.append(ValidationIssue("invalid_latitude", "lat must be within [-90, 90]."))
        if not -180 <= metadata.longitude <= 180:
            issues.append(ValidationIssue("invalid_longitude", "lon must be within [-180, 180]."))
        if metadata.capacity is not None and metadata.capacity < 0:
            issues.append(ValidationIssue("invalid_capacity", "capacity cannot be negative."))
        return issues

    @staticmethod
    def _status_issues(
        status: StationStatus, capacities: dict[str, int | None], status_updated_at: datetime
    ) -> list[ValidationIssue]:
        issues = []
        if not status.station_id.strip():
            issues.append(ValidationIssue("missing_station_id", "station_id must be non-empty."))
        if status.station_id not in capacities:
            issues.append(
                ValidationIssue("unknown_station_id", "No valid station metadata was supplied.")
            )
        if status.last_reported > status_updated_at:
            issues.append(
                ValidationIssue(
                    "invalid_source_timestamp", "last_reported is after feed last_updated."
                )
            )
        inventory = (
            status.vehicles_available,
            status.vehicles_disabled,
            status.docks_available,
            status.docks_disabled,
        )
        if any(value < 0 for value in inventory):
            issues.append(
                ValidationIssue("negative_inventory", "GBFS inventory counts cannot be negative.")
            )
        capacity = capacities.get(status.station_id)
        if capacity is not None and sum(inventory) > capacity:
            issues.append(
                ValidationIssue(
                    "capacity_inconsistency", "Station inventory exceeds published capacity."
                )
            )
        if not status.is_installed and (status.is_renting or status.is_returning):
            issues.append(
                ValidationIssue(
                    "invalid_status_flags", "An uninstalled station cannot be renting or returning."
                )
            )
        return issues


def _ttl(seconds: int) -> timedelta:
    return timedelta(seconds=seconds)
