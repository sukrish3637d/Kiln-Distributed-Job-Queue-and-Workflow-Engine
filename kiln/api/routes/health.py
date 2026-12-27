from typing import Annotated

import asyncpg
from fastapi import APIRouter, Depends, Response

from kiln.api.deps import get_pool
from kiln.api.errors import ProblemDetailError
from kiln.observability.metrics import metrics_response

router = APIRouter(tags=["health"])


@router.get("/healthz")
async def healthz() -> dict[str, str]:
    """Liveness probe."""
    return {"status": "ok"}


@router.get("/readyz")
async def readyz(pool: Annotated[asyncpg.Pool, Depends(get_pool)]) -> dict[str, str]:
    """Readiness probe verifying PostgreSQL connectivity."""
    try:
        async with pool.acquire() as conn:
            await conn.fetchval("SELECT 1")
    except Exception as exc:
        raise ProblemDetailError(
            status_code=503,
            title="Service Unavailable",
            detail="Database connectivity check failed.",
        ) from exc
    return {"status": "ready"}


@router.get("/metrics")
async def metrics() -> Response:
    """Prometheus scrape endpoint exposing process-wide Kiln metrics."""
    return metrics_response()
