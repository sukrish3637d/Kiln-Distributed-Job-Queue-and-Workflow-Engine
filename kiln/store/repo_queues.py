from datetime import datetime
from pathlib import Path
from uuid import UUID

import asyncpg
from pydantic import BaseModel

from kiln.queue.state import new_uuid7

_SQL_DIR = Path(__file__).resolve().parent / "sql"
_CREATE_QUEUE_SQL = (_SQL_DIR / "create_queue.sql").read_text(encoding="utf-8")
_GET_QUEUE_SQL = (_SQL_DIR / "get_queue.sql").read_text(encoding="utf-8")
_LIST_QUEUES_SQL = (_SQL_DIR / "list_queues.sql").read_text(encoding="utf-8")
_UPDATE_QUEUE_SQL = (_SQL_DIR / "update_queue.sql").read_text(encoding="utf-8")
_GET_QUEUE_STATS_SQL = (_SQL_DIR / "get_queue_stats.sql").read_text(encoding="utf-8")


class QueueRecord(BaseModel):
    """Database record for a tenant queue configuration."""

    id: UUID
    org_id: UUID
    name: str
    max_concurrency: int
    rate_limit_per_sec: int
    default_timeout_s: int
    default_max_attempts: int
    paused: bool
    retry_base_s: float
    retry_cap_s: float
    created_at: datetime


class QueueStats(BaseModel):
    """Live depth and age metrics for a tenant queue."""

    queue: str
    depths: dict[str, int]
    oldest_pending_age_s: float | None = None
    dlq_depth: int


class QueueRepository:
    """Async repository for tenant-scoped queue configuration and stats."""

    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool

    async def create_queue(
        self,
        *,
        org_id: UUID,
        name: str,
        max_concurrency: int = 100,
        rate_limit_per_sec: int = 1000,
        default_timeout_s: int = 300,
        default_max_attempts: int = 3,
        paused: bool = False,
        retry_base_s: float = 2.0,
        retry_cap_s: float = 600.0,
    ) -> QueueRecord:
        """Create a new queue policy scoped to `org_id`."""
        queue_id = new_uuid7()
        async with self._pool.acquire() as conn:
            row = await conn.fetchrow(
                _CREATE_QUEUE_SQL,
                queue_id,
                org_id,
                name,
                max_concurrency,
                rate_limit_per_sec,
                default_timeout_s,
                default_max_attempts,
                paused,
                retry_base_s,
                retry_cap_s,
            )
        if row is None:
            raise RuntimeError("create_queue returned no row.")
        return QueueRecord.model_validate(dict(row))

    async def get_queue(self, org_id: UUID, name: str) -> QueueRecord | None:
        """Fetch a queue configuration by `(org_id, name)`."""
        async with self._pool.acquire() as conn:
            row = await conn.fetchrow(_GET_QUEUE_SQL, org_id, name)
        if row is None:
            return None
        return QueueRecord.model_validate(dict(row))

    async def list_queues(self, org_id: UUID) -> list[QueueRecord]:
        """List all configured queues for `org_id`."""
        async with self._pool.acquire() as conn:
            rows = await conn.fetch(_LIST_QUEUES_SQL, org_id)
        return [QueueRecord.model_validate(dict(row)) for row in rows]

    async def update_queue(
        self,
        *,
        org_id: UUID,
        name: str,
        max_concurrency: int | None = None,
        rate_limit_per_sec: int | None = None,
        default_timeout_s: int | None = None,
        default_max_attempts: int | None = None,
        paused: bool | None = None,
        retry_base_s: float | None = None,
        retry_cap_s: float | None = None,
    ) -> QueueRecord | None:
        """Update selected queue configuration fields for `(org_id, name)`."""
        async with self._pool.acquire() as conn:
            row = await conn.fetchrow(
                _UPDATE_QUEUE_SQL,
                org_id,
                name,
                max_concurrency,
                rate_limit_per_sec,
                default_timeout_s,
                default_max_attempts,
                paused,
                retry_base_s,
                retry_cap_s,
            )
        if row is None:
            return None
        return QueueRecord.model_validate(dict(row))

    async def get_queue_stats(self, org_id: UUID, name: str) -> QueueStats:
        """Return live status depths, oldest pending age, and active DLQ depth."""
        async with self._pool.acquire() as conn:
            row = await conn.fetchrow(_GET_QUEUE_STATS_SQL, org_id, name)
        if row is None:
            raise RuntimeError("get_queue_stats returned no row.")
        depths = {
            "scheduled": int(row["scheduled"]),
            "pending": int(row["pending"]),
            "running": int(row["running"]),
            "succeeded": int(row["succeeded"]),
            "dead": int(row["dead"]),
            "blocked": int(row["blocked"]),
            "cancelled": int(row["cancelled"]),
        }
        oldest_age = (
            float(row["oldest_pending_age_s"])
            if row["oldest_pending_age_s"] is not None
            else None
        )
        return QueueStats(
            queue=name,
            depths=depths,
            oldest_pending_age_s=oldest_age,
            dlq_depth=int(row["dlq_depth"]),
        )
