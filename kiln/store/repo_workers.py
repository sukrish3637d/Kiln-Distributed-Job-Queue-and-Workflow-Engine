from datetime import datetime
from pathlib import Path
from uuid import UUID

import asyncpg
from pydantic import BaseModel

from kiln.queue.state import new_uuid7

_SQL_DIR = Path(__file__).resolve().parent / "sql"
_REGISTER_WORKER_SQL = (_SQL_DIR / "register_worker.sql").read_text(encoding="utf-8")
_TOUCH_WORKER_SQL = (_SQL_DIR / "touch_worker.sql").read_text(encoding="utf-8")
_LIST_WORKERS_SQL = (_SQL_DIR / "list_workers.sql").read_text(encoding="utf-8")


class WorkerRecord(BaseModel):
    """Database record for a registered worker."""

    id: UUID
    org_id: UUID
    last_heartbeat_at: datetime
    hostname: str | None = None
    pid: int | None = None
    queues: list[str] | None = None
    concurrency: int | None = None
    version: str | None = None
    created_at: datetime | None = None


class WorkerRepository:
    """Async repository for tenant-scoped worker registration, heartbeats, and listing."""

    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool

    async def register(
        self,
        *,
        org_id: UUID,
        hostname: str,
        pid: int,
        queues: list[str],
        concurrency: int,
        version: str,
    ) -> WorkerRecord:
        """Register a new worker instance and return its generated UUIDv7 identity."""
        worker_id = new_uuid7()
        async with self._pool.acquire() as conn:
            row = await conn.fetchrow(
                _REGISTER_WORKER_SQL,
                worker_id,
                org_id,
                hostname,
                pid,
                queues,
                concurrency,
                version,
            )
        if row is None:
            raise RuntimeError("register_worker returned no row.")
        return WorkerRecord.model_validate(dict(row))

    async def touch(self, org_id: UUID, worker_id: UUID) -> None:
        """Update `last_heartbeat_at` for an active worker."""
        async with self._pool.acquire() as conn:
            await conn.execute(_TOUCH_WORKER_SQL, org_id, worker_id)

    async def list_workers(self, org_id: UUID, *, limit: int = 100) -> list[WorkerRecord]:
        """List workers for an organization ordered by most recent heartbeat."""
        async with self._pool.acquire() as conn:
            rows = await conn.fetch(_LIST_WORKERS_SQL, org_id, limit)
        return [WorkerRecord.model_validate(dict(row)) for row in rows]
