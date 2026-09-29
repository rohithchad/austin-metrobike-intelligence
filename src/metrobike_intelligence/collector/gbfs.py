"""Schema-aware client for Austin MetroBike's GBFS 3.0 feeds."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from time import sleep
from typing import Any

import httpx

DEFAULT_DISCOVERY_URL = "https://austin.publicbikesystem.net/customer/gbfs/v3.0/gbfs.json"
REQUIRED_FEEDS = frozenset({"station_information", "station_status"})
RETRYABLE_STATUS_CODES = frozenset({408, 429, 500, 502, 503, 504})


class GBFSError(RuntimeError):
    """Base error for failures communicating with or decoding a GBFS feed."""


class GBFSHTTPError(GBFSError):
    """A feed could not be retrieved after the configured retry policy."""


class GBFSSchemaError(GBFSError):
    """A feed did not have the expected GBFS 3.0 structure."""


@dataclass(frozen=True)
class LocalizedText:
    text: str
    language: str


@dataclass(frozen=True)
class VehicleDockCapacity:
    vehicle_type_ids: tuple[str, ...]
    count: int


@dataclass(frozen=True)
class VehicleTypeAvailability:
    vehicle_type_id: str
    count: int


@dataclass(frozen=True)
class StationMetadata:
    station_id: str
    external_id: str | None
    names: tuple[LocalizedText, ...]
    latitude: float
    longitude: float
    capacity: int | None
    address: str | None
    is_charging_station: bool | None
    is_virtual_station: bool | None
    rental_methods: tuple[str, ...]
    vehicle_docks_capacity: tuple[VehicleDockCapacity, ...]

    @property
    def display_name(self) -> str:
        """Prefer the English name while preserving a usable fallback."""
        return next((item.text for item in self.names if item.language == "en"), self.names[0].text)


@dataclass(frozen=True)
class StationStatus:
    station_id: str
    vehicles_available: int
    vehicles_disabled: int
    docks_available: int
    docks_disabled: int
    last_reported: datetime
    is_installed: bool
    is_renting: bool
    is_returning: bool
    vehicle_docks_available: tuple[VehicleDockCapacity, ...]
    vehicle_types_available: tuple[VehicleTypeAvailability, ...]


@dataclass(frozen=True)
class GBFSFeed:
    last_updated: datetime
    ttl_seconds: int
    version: str


@dataclass(frozen=True)
class StationSnapshot:
    """A matched station metadata/status retrieval from the current source feeds."""

    discovery: GBFSFeed
    information: GBFSFeed
    status: GBFSFeed
    metadata: tuple[StationMetadata, ...]
    statuses: tuple[StationStatus, ...]
    raw_discovery: Mapping[str, Any]
    raw_information: Mapping[str, Any]
    raw_status: Mapping[str, Any]

    @property
    def poll_after_seconds(self) -> int:
        """Do not request another snapshot sooner than any source's advertised TTL."""
        return max(
            self.discovery.ttl_seconds,
            self.information.ttl_seconds,
            self.status.ttl_seconds,
        )


def _mapping(value: Any, location: str) -> Mapping[str, Any]:
    if not isinstance(value, Mapping):
        raise GBFSSchemaError(f"Expected object at {location}")
    return value


def _string(value: Any, location: str) -> str:
    if not isinstance(value, str) or not value:
        raise GBFSSchemaError(f"Expected non-empty string at {location}")
    return value


def _integer(value: Any, location: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise GBFSSchemaError(f"Expected integer at {location}")
    return value


def _number(value: Any, location: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise GBFSSchemaError(f"Expected number at {location}")
    return float(value)


def _boolean(value: Any, location: str) -> bool:
    if not isinstance(value, bool):
        raise GBFSSchemaError(f"Expected boolean at {location}")
    return value


def _timestamp(value: Any, location: str) -> datetime:
    try:
        parsed = datetime.fromisoformat(_string(value, location).replace("Z", "+00:00"))
    except ValueError as error:
        raise GBFSSchemaError(f"Expected RFC 3339 timestamp at {location}") from error
    if parsed.tzinfo is None:
        raise GBFSSchemaError(f"Expected timezone-aware timestamp at {location}")
    return parsed.astimezone(UTC)


def _feed_header(payload: Mapping[str, Any], location: str) -> GBFSFeed:
    return GBFSFeed(
        last_updated=_timestamp(payload.get("last_updated"), f"{location}.last_updated"),
        ttl_seconds=_integer(payload.get("ttl"), f"{location}.ttl"),
        version=_string(payload.get("version"), f"{location}.version"),
    )


def _localized_texts(value: Any, location: str) -> tuple[LocalizedText, ...]:
    if not isinstance(value, list) or not value:
        raise GBFSSchemaError(f"Expected non-empty array at {location}")
    texts = []
    for index, item in enumerate(value):
        item_location = f"{location}[{index}]"
        record = _mapping(item, item_location)
        texts.append(
            LocalizedText(
                text=_string(record.get("text"), f"{item_location}.text"),
                language=_string(record.get("language"), f"{item_location}.language"),
            )
        )
    return tuple(texts)


def _dock_capacities(value: Any, location: str) -> tuple[VehicleDockCapacity, ...]:
    if not isinstance(value, list):
        raise GBFSSchemaError(f"Expected array at {location}")
    capacities = []
    for index, item in enumerate(value):
        record = _mapping(item, f"{location}[{index}]")
        type_ids = record.get("vehicle_type_ids")
        if not isinstance(type_ids, list) or not all(isinstance(item, str) for item in type_ids):
            raise GBFSSchemaError(f"Expected string array at {location}[{index}].vehicle_type_ids")
        capacities.append(
            VehicleDockCapacity(
                vehicle_type_ids=tuple(type_ids),
                count=_integer(record.get("count"), f"{location}[{index}].count"),
            )
        )
    return tuple(capacities)


def _optional_string(value: Any, location: str) -> str | None:
    if value is None:
        return None
    return _string(value, location)


def _optional_integer(value: Any, location: str) -> int | None:
    if value is None:
        return None
    return _integer(value, location)


def _optional_boolean(value: Any, location: str) -> bool | None:
    if value is None:
        return None
    return _boolean(value, location)


class AustinGBFSClient:
    """Retrieve and normalize Austin's published GBFS 3.0 station feeds."""

    def __init__(
        self,
        discovery_url: str = DEFAULT_DISCOVERY_URL,
        *,
        timeout_seconds: float = 10.0,
        max_attempts: int = 3,
        backoff_seconds: float = 0.5,
        client: httpx.Client | None = None,
        sleeper: Callable[[float], None] = sleep,
    ) -> None:
        if max_attempts < 1:
            raise ValueError("max_attempts must be at least 1")
        self.discovery_url = discovery_url
        self.timeout_seconds = timeout_seconds
        self.max_attempts = max_attempts
        self.backoff_seconds = backoff_seconds
        self._client = client or httpx.Client(timeout=httpx.Timeout(timeout_seconds))
        self._owns_client = client is None
        self._sleeper = sleeper

    def __enter__(self) -> AustinGBFSClient:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def close(self) -> None:
        if self._owns_client:
            self._client.close()

    def fetch_snapshot(self) -> StationSnapshot:
        """Fetch the discovery document and the feeds it currently advertises."""
        discovery_payload = self._get_json(self.discovery_url)
        discovery_header = _feed_header(discovery_payload, "discovery")
        feeds = self._discover_feed_urls(discovery_payload)
        information_payload = self._get_json(feeds["station_information"])
        status_payload = self._get_json(feeds["station_status"])
        return StationSnapshot(
            discovery=discovery_header,
            information=_feed_header(information_payload, "station_information"),
            status=_feed_header(status_payload, "station_status"),
            metadata=self._parse_metadata(information_payload),
            statuses=self._parse_statuses(status_payload),
            raw_discovery=discovery_payload,
            raw_information=information_payload,
            raw_status=status_payload,
        )

    def _get_json(self, url: str) -> Mapping[str, Any]:
        last_error: Exception | None = None
        for attempt in range(1, self.max_attempts + 1):
            try:
                response = self._client.get(url, timeout=self.timeout_seconds)
                if response.status_code in RETRYABLE_STATUS_CODES:
                    raise GBFSHTTPError(f"Retryable HTTP {response.status_code} from {url}")
                response.raise_for_status()
                return _mapping(response.json(), f"response from {url}")
            except (httpx.HTTPError, ValueError, GBFSHTTPError) as error:
                last_error = error
                if attempt == self.max_attempts:
                    break
                self._sleeper(self.backoff_seconds * (2 ** (attempt - 1)))
        raise GBFSHTTPError(
            f"Unable to retrieve GBFS feed {url} after {self.max_attempts} attempts: {last_error}"
        ) from last_error

    def _discover_feed_urls(self, payload: Mapping[str, Any]) -> dict[str, str]:
        feeds = _mapping(payload.get("data"), "discovery.data").get("feeds")
        if not isinstance(feeds, list):
            raise GBFSSchemaError("Expected array at discovery.data.feeds")
        urls: dict[str, str] = {}
        for index, item in enumerate(feeds):
            feed = _mapping(item, f"discovery.data.feeds[{index}]")
            name = _string(feed.get("name"), f"discovery.data.feeds[{index}].name")
            urls[name] = _string(feed.get("url"), f"discovery.data.feeds[{index}].url")
        missing = REQUIRED_FEEDS - urls.keys()
        if missing:
            missing_names = ", ".join(sorted(missing))
            raise GBFSSchemaError(f"Discovery document is missing required feeds: {missing_names}")
        return urls

    def _parse_metadata(self, payload: Mapping[str, Any]) -> tuple[StationMetadata, ...]:
        stations = _mapping(payload.get("data"), "station_information.data").get("stations")
        if not isinstance(stations, list):
            raise GBFSSchemaError("Expected array at station_information.data.stations")
        return tuple(
            self._parse_metadata_station(item, index) for index, item in enumerate(stations)
        )

    def _parse_metadata_station(self, value: Any, index: int) -> StationMetadata:
        location = f"station_information.data.stations[{index}]"
        station = _mapping(value, location)
        rental_methods = station.get("rental_methods", [])
        valid_rental_methods = isinstance(rental_methods, list) and all(
            isinstance(item, str) for item in rental_methods
        )
        if not valid_rental_methods:
            raise GBFSSchemaError(f"Expected string array at {location}.rental_methods")
        return StationMetadata(
            station_id=_string(station.get("station_id"), f"{location}.station_id"),
            external_id=_optional_string(station.get("external_id"), f"{location}.external_id"),
            names=_localized_texts(station.get("name"), f"{location}.name"),
            latitude=_number(station.get("lat"), f"{location}.lat"),
            longitude=_number(station.get("lon"), f"{location}.lon"),
            capacity=_optional_integer(station.get("capacity"), f"{location}.capacity"),
            address=_optional_string(station.get("address"), f"{location}.address"),
            is_charging_station=_optional_boolean(
                station.get("is_charging_station"), f"{location}.is_charging_station"
            ),
            is_virtual_station=_optional_boolean(
                station.get("is_virtual_station"), f"{location}.is_virtual_station"
            ),
            rental_methods=tuple(rental_methods),
            vehicle_docks_capacity=_dock_capacities(
                station.get("vehicle_docks_capacity", []), f"{location}.vehicle_docks_capacity"
            ),
        )

    def _parse_statuses(self, payload: Mapping[str, Any]) -> tuple[StationStatus, ...]:
        stations = _mapping(payload.get("data"), "station_status.data").get("stations")
        if not isinstance(stations, list):
            raise GBFSSchemaError("Expected array at station_status.data.stations")
        return tuple(self._parse_status_station(item, index) for index, item in enumerate(stations))

    def _parse_status_station(self, value: Any, index: int) -> StationStatus:
        location = f"station_status.data.stations[{index}]"
        station = _mapping(value, location)
        types = station.get("vehicle_types_available", [])
        if not isinstance(types, list):
            raise GBFSSchemaError(f"Expected array at {location}.vehicle_types_available")
        return StationStatus(
            station_id=_string(station.get("station_id"), f"{location}.station_id"),
            vehicles_available=_integer(
                station.get("num_vehicles_available"), f"{location}.num_vehicles_available"
            ),
            vehicles_disabled=_integer(
                station.get("num_vehicles_disabled"), f"{location}.num_vehicles_disabled"
            ),
            docks_available=_integer(
                station.get("num_docks_available"), f"{location}.num_docks_available"
            ),
            docks_disabled=_integer(
                station.get("num_docks_disabled"), f"{location}.num_docks_disabled"
            ),
            last_reported=_timestamp(station.get("last_reported"), f"{location}.last_reported"),
            is_installed=_boolean(station.get("is_installed"), f"{location}.is_installed"),
            is_renting=_boolean(station.get("is_renting"), f"{location}.is_renting"),
            is_returning=_boolean(station.get("is_returning"), f"{location}.is_returning"),
            vehicle_docks_available=_dock_capacities(
                station.get("vehicle_docks_available", []), f"{location}.vehicle_docks_available"
            ),
            vehicle_types_available=tuple(
                VehicleTypeAvailability(
                    vehicle_type_id=_string(
                        _mapping(item, f"{location}.vehicle_types_available[{type_index}]").get(
                            "vehicle_type_id"
                        ),
                        f"{location}.vehicle_types_available[{type_index}].vehicle_type_id",
                    ),
                    count=_integer(
                        _mapping(
                            item, f"{location}.vehicle_types_available[{type_index}]"
                        ).get("count"),
                        f"{location}.vehicle_types_available[{type_index}].count",
                    ),
                )
                for type_index, item in enumerate(types)
            ),
        )
