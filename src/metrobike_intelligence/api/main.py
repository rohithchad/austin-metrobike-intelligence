"""HTTP entry point for MetroBike intelligence consumers."""

from dataclasses import asdict
from datetime import UTC, datetime
from typing import Annotated

from fastapi import FastAPI, HTTPException, Query

from metrobike_intelligence.logging import configure_logging
from metrobike_intelligence.recommendations import (
    DEFAULT_MAX_DISTANCE_METERS,
    RecommendationMode,
    load_recommendation_candidates,
    recommend_stations,
)
from metrobike_intelligence.storage.postgres import connect

configure_logging()

app = FastAPI(title="Austin MetroBike Intelligence", version="0.1.0")


@app.get("/health", tags=["operations"])
def health() -> dict[str, str]:
    """Return a lightweight liveness response."""
    return {"status": "ok"}


@app.get("/recommendations", tags=["recommendations"])
def recommendations(
    latitude: Annotated[float, Query(ge=-90, le=90)],
    longitude: Annotated[float, Query(ge=-180, le=180)],
    mode: RecommendationMode,
    max_distance_meters: Annotated[float, Query(gt=0, le=10_000)] = (DEFAULT_MAX_DISTANCE_METERS),
    requested_at: datetime | None = None,
) -> dict:
    """Rank up to three nearby stations for pickup or return."""
    evaluation_time = requested_at or datetime.now(UTC)
    if evaluation_time.tzinfo is None:
        raise HTTPException(status_code=422, detail="requested_at must include a timezone")
    try:
        with connect() as connection:
            candidates = load_recommendation_candidates(connection, requested_at=evaluation_time)
    except Exception as error:
        raise HTTPException(
            status_code=503,
            detail="station recommendation data is temporarily unavailable",
        ) from error
    result = recommend_stations(
        candidates,
        user_latitude=latitude,
        user_longitude=longitude,
        mode=mode,
        requested_at=evaluation_time,
        max_distance_meters=max_distance_meters,
    )
    return asdict(result)
