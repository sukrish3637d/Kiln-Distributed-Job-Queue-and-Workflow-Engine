from __future__ import annotations

import asyncio
import time

from fastapi import Response
from prometheus_client import (
    CONTENT_TYPE_LATEST,
    REGISTRY,
    Counter,
    Gauge,
    Histogram,
    generate_latest,
    start_http_server,
)

# HTTP metrics (low-cardinality route templates only)
HTTP_REQUESTS_TOTAL = Counter(
    "kiln_http_requests_total",
    "Total HTTP requests processed.",
    ["method", "route", "status_class"],
)
HTTP_REQUEST_DURATION_SECONDS = Histogram(
    "kiln_http_request_duration_seconds",
    "HTTP request latency in seconds.",
    ["method", "route"],
)

# Job lifecycle metrics
JOBS_ENQUEUED_TOTAL = Counter(
    "kiln_jobs_enqueued_total",
    "Total jobs enqueued.",
    ["queue", "replayed"],
)
JOBS_CLAIMED_TOTAL = Counter(
    "kiln_jobs_claimed_total",
    "Total jobs claimed by workers.",
    ["queue"],
)
JOBS_COMPLETED_TOTAL = Counter(
    "kiln_jobs_completed_total",
    "Total job attempt outcomes.",
    ["queue", "outcome"],
)
JOB_DURATION_SECONDS = Histogram(
    "kiln_job_duration_seconds",
    "Job attempt execution duration in seconds.",
    ["queue", "outcome"],
)
JOB_WAIT_SECONDS = Histogram(
    "kiln_job_wait_seconds",
    "Job queue wait time from run_at to claim in seconds.",
    ["queue"],
)
DLQ_ACTIONS_TOTAL = Counter(
    "kiln_dlq_actions_total",
    "Dead-letter queue lifecycle actions.",
    ["action"],
)

# gRPC dispatcher metrics
GRPC_REQUESTS_TOTAL = Counter(
    "kiln_grpc_requests_total",
    "Total gRPC dispatcher requests handled.",
    ["method", "code"],
)
GRPC_REQUEST_DURATION_SECONDS = Histogram(
    "kiln_grpc_request_duration_seconds",
    "gRPC dispatcher request duration in seconds.",
    ["method"],
)
HEARTBEAT_ACTIVE_STREAMS = Gauge(
    "kiln_heartbeat_active_streams",
    "Currently active worker heartbeat streams.",
)

# Auth cache, rate limiting, quotas, and Redis degradation
AUTH_CACHE_TOTAL = Counter(
    "kiln_auth_cache_total",
    "API key verification cache lookups.",
    ["result"],
)
RATELIMIT_DECISIONS_TOTAL = Counter(
    "kiln_ratelimit_decisions_total",
    "Rate limiter decisions.",
    ["allowed", "degraded"],
)
RATELIMIT_DEGRADED_TOTAL = Counter(
    "kiln_ratelimit_degraded_total",
    "Rate limit checks degraded due to Redis unavailability.",
)
WAKEUP_DEGRADED_TOTAL = Counter(
    "kiln_wakeup_degraded_total",
    "Wakeup bus operations degraded due to Redis unavailability.",
)
QUOTA_EXCEEDED_TOTAL = Counter(
    "kiln_quota_exceeded_total",
    "Quota rejections by quota type.",
    ["quota"],
)

# Scheduler loop and leader metrics
SCHEDULER_IS_LEADER = Gauge(
    "kiln_scheduler_is_leader",
    "Whether this scheduler instance currently holds the leader lock (1 or 0).",
)
SCHEDULER_SWEEP_TOTAL = Counter(
    "kiln_scheduler_sweep_total",
    "Scheduler sweep executions.",
    ["loop", "status"],
)
SCHEDULER_SWEEP_DURATION_SECONDS = Histogram(
    "kiln_scheduler_sweep_duration_seconds",
    "Scheduler sweep execution duration in seconds.",
    ["loop"],
)
SCHEDULER_ITEMS_PROCESSED_TOTAL = Counter(
    "kiln_scheduler_items_processed_total",
    "Items processed by scheduler loops.",
    ["loop"],
)

# Asyncio event-loop health
EVENT_LOOP_LAG_SECONDS = Histogram(
    "kiln_event_loop_lag_seconds",
    "Asyncio event loop scheduling lag in seconds.",
    buckets=(0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5),
)
EVENT_LOOP_LAG_LAST_SECONDS = Gauge(
    "kiln_event_loop_lag_last_seconds",
    "Latest measured asyncio event loop lag in seconds.",
)

_STARTED_METRICS_PORTS: set[int] = set()


async def monitor_event_loop_lag(
    stop_event: asyncio.Event,
    *,
    interval_s: float = 0.5,
) -> None:
    """Measure event-loop wake-up lag periodically until `stop_event` is set."""
    safe_interval = max(0.05, interval_s)
    while not stop_event.is_set():
        expected = time.monotonic() + safe_interval
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=safe_interval)
            return
        except TimeoutError:
            lag = max(0.0, time.monotonic() - expected)
            EVENT_LOOP_LAG_SECONDS.observe(lag)
            EVENT_LOOP_LAG_LAST_SECONDS.set(lag)


def start_metrics_http_server(port: int, addr: str = "0.0.0.0") -> None:
    """Expose Prometheus `/metrics` on a standalone background HTTP port when `port > 0`."""
    if port <= 0 or port in _STARTED_METRICS_PORTS:
        return
    start_http_server(port, addr=addr, registry=REGISTRY)
    _STARTED_METRICS_PORTS.add(port)


def metrics_response() -> Response:
    """Render the default Prometheus registry in exposition text format."""
    return Response(content=generate_latest(REGISTRY), media_type=CONTENT_TYPE_LATEST)
