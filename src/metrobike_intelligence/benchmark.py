"""Reproducible live boundary benchmarks for Milestone 19 verification.

This command only reads the public GBFS feed and local HTTP services. It does not
create observations, consume Kafka offsets, or mutate PostgreSQL.
"""

from __future__ import annotations

import argparse
import json
import math
from collections.abc import Callable, Sequence
from statistics import mean
from time import perf_counter
from typing import Any

import httpx

from metrobike_intelligence.collector.gbfs import AustinGBFSClient

API_REQUESTS = (
    ("health", "/health", None),
    ("stations", "/stations", {"limit": 200}),
    ("forecasts_30m", "/forecasts", {"horizon_minutes": 30, "limit": 1_000}),
    (
        "pickup_recommendations",
        "/recommendations",
        {"latitude": 30.285, "longitude": -97.735, "mode": "pickup"},
    ),
    ("model_metrics", "/models/metrics", None),
    ("pipeline_status", "/pipelines/status", None),
    ("monitoring", "/monitoring", None),
)


def summarize_seconds(durations: Sequence[float]) -> dict[str, float | int]:
    """Return transparent wall-clock latency statistics in milliseconds."""
    if not durations:
        raise ValueError("at least one duration is required")
    ordered_ms = sorted(duration * 1_000 for duration in durations)
    p95_index = max(0, math.ceil(0.95 * len(ordered_ms)) - 1)
    return {
        "samples": len(ordered_ms),
        "minimum_ms": round(ordered_ms[0], 3),
        "mean_ms": round(mean(ordered_ms), 3),
        "p50_ms": round(ordered_ms[(len(ordered_ms) - 1) // 2], 3),
        "p95_ms": round(ordered_ms[p95_index], 3),
        "maximum_ms": round(ordered_ms[-1], 3),
    }


def benchmark_get(
    client: httpx.Client,
    path: str,
    *,
    params: dict[str, Any] | None,
    samples: int,
    clock: Callable[[], float] = perf_counter,
) -> dict[str, Any]:
    """Measure successful GET requests and retain response-size evidence."""
    if samples < 1:
        raise ValueError("samples must be at least 1")
    durations: list[float] = []
    statuses: set[int] = set()
    response_bytes: list[int] = []
    for _ in range(samples):
        started = clock()
        response = client.get(path, params=params)
        durations.append(clock() - started)
        statuses.add(response.status_code)
        response.raise_for_status()
        response_bytes.append(len(response.content))
    return {
        **summarize_seconds(durations),
        "status_codes": sorted(statuses),
        "response_bytes": {
            "minimum": min(response_bytes),
            "maximum": max(response_bytes),
        },
    }


def benchmark_api(
    base_url: str,
    *,
    samples: int,
    transport: httpx.BaseTransport | None = None,
) -> dict[str, Any]:
    """Benchmark every consumer-facing API boundary used by Streamlit."""
    results: dict[str, Any] = {}
    with httpx.Client(
        base_url=base_url.rstrip("/"),
        timeout=httpx.Timeout(15.0, connect=3.0),
        transport=transport,
    ) as client:
        for name, path, params in API_REQUESTS:
            results[name] = benchmark_get(client, path, params=params, samples=samples)
    return results


def benchmark_gbfs() -> dict[str, Any]:
    """Measure one genuine, normalized three-document GBFS retrieval."""
    started = perf_counter()
    with AustinGBFSClient() as client:
        snapshot = client.fetch_snapshot()
    duration = perf_counter() - started
    return {
        "duration_ms": round(duration * 1_000, 3),
        "metadata_records": len(snapshot.metadata),
        "status_records": len(snapshot.statuses),
        "source_last_updated": snapshot.status.last_updated.isoformat(),
        "published_ttl_seconds": snapshot.poll_after_seconds,
    }


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--api-url", default="http://localhost:8000")
    parser.add_argument("--dashboard-url", default="http://localhost:8501")
    parser.add_argument("--samples", type=int, default=20)
    parser.add_argument("--skip-gbfs", action="store_true")
    return parser.parse_args()


def main() -> None:
    args = _parse_args()
    if args.samples < 1:
        raise SystemExit("--samples must be at least 1")
    report: dict[str, Any] = {
        "api": benchmark_api(args.api_url, samples=args.samples),
    }
    with httpx.Client(timeout=httpx.Timeout(10.0, connect=3.0)) as client:
        report["streamlit_health"] = benchmark_get(
            client,
            f"{args.dashboard_url.rstrip('/')}/_stcore/health",
            params=None,
            samples=args.samples,
        )
    if not args.skip_gbfs:
        report["gbfs"] = benchmark_gbfs()
    print(json.dumps(report, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
