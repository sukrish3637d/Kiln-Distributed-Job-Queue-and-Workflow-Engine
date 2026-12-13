from datetime import datetime
from pathlib import Path
from typing import Any
from uuid import UUID

import asyncpg
from pydantic import BaseModel

from kiln.queue.state import JobStatus, new_uuid7

_SQL_DIR = Path(__file__).resolve().parent / "sql"
_ENQUEUE_JOB_SQL = (_SQL_DIR / "enqueue_job.sql").read_text(encoding="utf-8")
_GET_JOB_SQL = (_SQL_DIR / "get_job.sql").read_text(encoding="utf-8")
_CLAIM_JOBS_SQL = (_SQL_DIR / "claim_jobs.sql").read_text(encoding="utf-8")


class JobRecord(BaseModel):
    """Database record for a job row."""

    id: UUID
    org_id: UUID
    queue: str
    status: JobStatus
    priority: int
    payload: dict[str, Any]
    payload_meta: dict[str, Any]
    result: dict[str, Any] | None = None
    idempotency_key: str | None = None
    run_at: datetime
    max_attempts: int
    attempts: int
    timeout_s: int
    lease_expires_at: datetime | None = None
    worker_id: UUID | None = None
    current_attempt_id: UUID | None = None
    workflow_id: UUID | None = None
    step_key: str | None = None
    cancel_requested: bool
    last_error: str | None = None
    created_at: datetime
    updated_at: datetime
    finished_at: datetime | None = None


class JobRepository:
    """Async repository for tenant-scoped job operations."""

    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool

    async def enqueue_job(
        self,
        *,
        org_id: UUID,
        queue: str,
        payload: dict[str, Any],
        priority: int = 5,
        idempotency_key: str | None = None,
        run_at: datetime | None = None,
        max_attempts: int = 3,
        timeout_s: int = 300,
        payload_meta: dict[str, Any] | None = None,
    ) -> JobRecord:
        """Insert a new job row and return the persisted record."""
        job_id = new_uuid7()
        meta = payload_meta if payload_meta is not None else {}
        async with self._pool.acquire() as conn:
            row = await conn.fetchrow(
                _ENQUEUE_JOB_SQL,
                job_id,
                org_id,
                queue,
                priority,
                payload,
                idempotency_key,
                run_at,
                max_attempts,
                timeout_s,
                meta,
            )
        if row is None:
            raise RuntimeError("enqueue_job returned no row.")
        return JobRecord.model_validate(dict(row))

    async def get_job(self, org_id: UUID, job_id: UUID) -> JobRecord | None:
        """Fetch a single job scoped to `org_id`."""
        async with self._pool.acquire() as conn:
            row = await conn.fetchrow(_GET_JOB_SQL, org_id, job_id)
        if row is None:
            return None
        return JobRecord.model_validate(dict(row))

    async def claim_jobs(
        self,
        *,
        org_id: UUID,
        queues: list[str],
        limit: int,
        worker_id: UUID,
        lease_seconds: int,
    ) -> list[JobRecord]:
        """Claim up to `limit` pending jobs atomically via `FOR UPDATE SKIP LOCKED`."""
        attempt_ids = [new_uuid7() for _ in range(limit)]
        async with self._pool.acquire() as conn:
            rows = await conn.fetch(
                _CLAIM_JOBS_SQL,
                org_id,
                queues,
                limit,
                worker_id,
                attempt_ids,
                lease_seconds,
            )
        return [JobRecord.model_validate(dict(row)) for row in rows]
