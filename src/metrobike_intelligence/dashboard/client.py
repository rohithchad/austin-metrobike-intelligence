"""Small HTTP client for the consumer dashboard's FastAPI boundary."""

from __future__ import annotations

from typing import Any

import httpx


class DashboardAPIError(RuntimeError):
    """A safe, user-displayable API failure."""


class DashboardAPI:
    def __init__(
        self,
        base_url: str,
        *,
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self._client = httpx.Client(
            base_url=self.base_url,
            timeout=httpx.Timeout(8.0, connect=3.0),
            transport=transport,
        )

    def close(self) -> None:
        self._client.close()

    def __enter__(self) -> DashboardAPI:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def health(self) -> dict[str, Any]:
        return self._get("/health")

    def stations(self) -> list[dict[str, Any]]:
        return self._get("/stations", params={"limit": 200})["items"]

    def forecasts(self, horizon_minutes: int) -> list[dict[str, Any]]:
        return self._get(
            "/forecasts",
            params={"horizon_minutes": horizon_minutes, "limit": 1_000},
        )["items"]

    def recommendations(
        self,
        *,
        latitude: float,
        longitude: float,
        mode: str,
    ) -> dict[str, Any]:
        return self._get(
            "/recommendations",
            params={"latitude": latitude, "longitude": longitude, "mode": mode},
        )

    def observations(self, station_id: str, *, limit: int = 10) -> dict[str, Any]:
        return self._get(f"/stations/{station_id}/observations", params={"limit": limit})

    def monitoring(self) -> dict[str, Any]:
        return self._get("/monitoring")

    def model_metrics(self) -> dict[str, Any]:
        return self._get("/models/metrics")

    def pipeline_status(self) -> dict[str, Any]:
        return self._get("/pipelines/status")

    def _get(self, path: str, *, params: dict[str, Any] | None = None) -> dict[str, Any]:
        try:
            response = self._client.get(path, params=params)
            response.raise_for_status()
            payload = response.json()
        except httpx.TimeoutException as error:
            raise DashboardAPIError("The MetroBike API timed out. Try again shortly.") from error
        except httpx.HTTPStatusError as error:
            detail = _response_detail(error.response)
            raise DashboardAPIError(
                f"The MetroBike API returned {error.response.status_code}: {detail}"
            ) from error
        except (httpx.RequestError, ValueError) as error:
            raise DashboardAPIError(
                "The MetroBike API is unavailable or returned an unreadable response."
            ) from error
        if not isinstance(payload, dict):
            raise DashboardAPIError("The MetroBike API returned an unexpected response shape.")
        return payload


def _response_detail(response: httpx.Response) -> str:
    try:
        detail = response.json().get("detail")
    except ValueError:
        detail = None
    return str(detail or "request failed")
