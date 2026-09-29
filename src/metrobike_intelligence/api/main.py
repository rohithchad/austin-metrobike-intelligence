"""HTTP entry point for MetroBike intelligence consumers."""

from fastapi import FastAPI

from metrobike_intelligence.logging import configure_logging

configure_logging()

app = FastAPI(title="Austin MetroBike Intelligence", version="0.1.0")


@app.get("/health", tags=["operations"])
def health() -> dict[str, str]:
    """Return a lightweight liveness response."""
    return {"status": "ok"}
