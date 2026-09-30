from __future__ import annotations

import json

import httpx
import pytest

from metrobike_intelligence.benchmark import benchmark_api, benchmark_get, summarize_seconds


def test_latency_summary_uses_observed_samples() -> None:
    assert summarize_seconds([0.001, 0.002, 0.003, 0.004, 0.100]) == {
        "samples": 5,
        "minimum_ms": 1.0,
        "mean_ms": 22.0,
        "p50_ms": 3.0,
        "p95_ms": 100.0,
        "maximum_ms": 100.0,
    }


def test_benchmark_get_rejects_empty_sample() -> None:
    with httpx.Client(transport=httpx.MockTransport(lambda _: httpx.Response(200))) as client:
        with pytest.raises(ValueError, match="samples must be at least 1"):
            benchmark_get(client, "/health", params=None, samples=0)


def test_api_benchmark_exercises_every_streamlit_boundary() -> None:
    seen: list[tuple[str, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append((request.url.path, request.url.query.decode()))
        return httpx.Response(200, json={"ok": True})

    result = benchmark_api(
        "http://api.test",
        samples=2,
        transport=httpx.MockTransport(handler),
    )

    assert set(result) == {
        "health",
        "stations",
        "forecasts_30m",
        "pickup_recommendations",
        "model_metrics",
        "pipeline_status",
        "monitoring",
    }
    assert all(item["samples"] == 2 for item in result.values())
    assert len(seen) == 14
    assert ("/forecasts", "horizon_minutes=30&limit=1000") in seen
    assert json.dumps(result)
