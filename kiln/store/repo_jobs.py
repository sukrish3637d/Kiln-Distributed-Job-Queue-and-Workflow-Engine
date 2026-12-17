from datetime import datetime
from pathlib import Path
from typing import Any
from uuid import UUID

import asyncpg
from pydantic import BaseModel

from kiln.queue.state import JobStatus, assert_transition, new_uuid7

_SQL_DIR = Path(__file__).resolve().parent / "sql"
_ENQUEUE_JOB_SQL = (_SQL_DIR / "enqueue_job.sql").read_text(encoding="utf-8")
_GET_JOB_SQL = (_SQL_DIR / "get_job.sql").read_text(encoding="utf-8")
_CLAIM_JOBS_SQL = (_SQL_DIR / "claim_jobs.sql").read_text(encoding="utf-8")
_INSERT_JOB_ATTEMPT_SQL = (_SQL_DIR / "insert_job_attempt.sql").read_text(encoding="utf-8")
_HEARTBEAT_JOB_SQL = (_SQL_DIR / "heartbeat_job.sql").read_text(encoding="utf-8")
_COMPLETE_JOB_SQL = (_SQL_DIR / "complete_job.sql").read_text(encoding="utf-8")
_FAIL_JOB_SQL = (_SQL_DIR / "fail_job.sql").read_text(encoding="utf-8")
_CLOSE_JOB_ATTEMPT_SQL = (_SQL_DIR / "close_job_attempt.sql").read_text(encoding="utf-8")
_GET_JOB_STATUS_SQL = (_SQL_DIR / "get_job_status.sql").read_text(encoding="utf-8")


class JobRecord(BaseModel):
    """Database record for a job row."""

    id: UUID
    org_id: UUID
    queue: str
    status: JobStatus
    priority: int
    payload: dict[str, Any]
    payload_meta: dict[str, Any]
    result: Any = None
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


class HeartbeatResult(BaseModel):
    """Outcome of a fenced lease-extension heartbeat."""

    accepted: bool
    stale: bool
    cancel_requested: bool = False
    lease_expires_at: datetime | None = None
    status: JobStatus | None = None
    reason: str = ""


class AckResult(BaseModel):
    """Outcome of a fenced job completion or failure acknowledgement."""

    accepted: bool
    stale: bool
    status: str = ""
    reason: str = ""
    queue: str | None = None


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
        """Claim up to `limit` pending jobs and record attempt rows in one transaction."""
        attempt_ids = [new_uuid7() for _ in range(limit)]
        async with self._pool.acquire() as conn, conn.transaction():
            rows = await conn.fetch(
                _CLAIM_JOBS_SQL,
                org_id,
                queues,
                limit,
                worker_id,
                attempt_ids,
                lease_seconds,
            )
            jobs = [JobRecord.model_validate(dict(row)) for row in rows]
            if jobs:
                assert_transition(JobStatus.PENDING, JobStatus.RUNNING)
                attempt_rows = [
                    (job.current_attempt_id, org_id, job.id, job.attempts, worker_id)
                    for job in jobs
                ]
                await conn.executemany(_INSERT_JOB_ATTEMPT_SQL, attempt_rows)
        return jobs

    async def heartbeat(
        self,
        *,
        org_id: UUID,
        job_id: UUID,
        attempt_id: UUID,
        worker_id: UUID,
        lease_s: int,
    ) -> HeartbeatResult:
        """Extend the lease for an active running attempt if fence conditions match."""
        async with self._pool.acquire() as conn:
            row = await conn.fetchrow(
                _HEARTBEAT_JOB_SQL,
                org_id,
                job_id,
                attempt_id,
                lease_s,
                worker_id,
            )
            if row is not None:
                return HeartbeatResult(
                    accepted=True,
                    stale=False,
                    cancel_requested=bool(row["cancel_requested"]),
                    lease_expires_at=row["lease_expires_at"],
                    status=JobStatus.RUNNING,
                )

            status_row = await conn.fetchrow(_GET_JOB_STATUS_SQL, org_id, job_id)
        if status_row is None:
            return HeartbeatResult(accepted=False, stale=True, reason="not_found")
        return HeartbeatResult(
            accepted=False,
            stale=True,
            status=JobStatus(str(status_row["status"])),
            reason="stale_attempt",
        )

    async def complete(
        self,
        *,
        org_id: UUID,
        job_id: UUID,
        attempt_id: UUID,
        worker_id: UUID,
        result: Any = None,
    ) -> AckResult:
        """Mark a fenced running job attempt as `succeeded` and close its attempt row."""
        async with self._pool.acquire() as conn, conn.transaction():
            row = await conn.fetchrow(
                _COMPLETE_JOB_SQL,
                org_id,
                job_id,
                attempt_id,
                result,
                worker_id,
            )
            if row is not None:
                target_status = JobStatus(str(row["status"]))
                assert_transition(JobStatus.RUNNING, target_status)
                await conn.execute(
                    _CLOSE_JOB_ATTEMPT_SQL,
                    org_id,
                    attempt_id,
                    job_id,
                    "succeeded",
                    None,
                )
                return AckResult(
                    accepted=True,
                    stale=False,
                    status=target_status.value,
                )

            status_row = await conn.fetchrow(_GET_JOB_STATUS_SQL, org_id, job_id)
        if status_row is None:
            return AckResult(accepted=False, stale=True, reason="not_found")
        return AckResult(
            accepted=False,
            stale=True,
            status=str(status_row["status"]),
            reason="stale_attempt",
        )

    async def fail(
        self,
        *,
        org_id: UUID,
        job_id: UUID,
        attempt_id: UUID,
        worker_id: UUID,
        error: str,
        retryable: bool,
    ) -> AckResult:
        """Record a job failure, transitioning to `scheduled` (retry) or `dead`."""
        async with self._pool.acquire() as conn, conn.transaction():
            row = await conn.fetchrow(
                _FAIL_JOB_SQL,
                org_id,
                job_id,
                attempt_id,
                retryable,
                error,
                worker_id,
            )
            if row is not None:
                target_status = JobStatus(str(row["status"]))
                assert_transition(JobStatus.RUNNING, target_status)
                outcome = "retry" if target_status == JobStatus.SCHEDULED else "failed"
                await conn.execute(
                    _CLOSE_JOB_ATTEMPT_SQL,
                    org_id,
                    attempt_id,
                    job_id,
                    outcome,
                    error,
                )
                return AckResult(
                    accepted=True,
                    stale=False,
                    status=target_status.value,
                    queue=str(row["queue"]),
                )

            status_row = await conn.fetchrow(_GET_JOB_STATUS_SQL, org_id, job_id)
        if status_row is None:
            return AckResult(accepted=False, stale=True, reason="not_found")
        return AckResult(
            accepted=False,
            stale=True,
            status=str(status_row["status"]),
            reason="stale_attempt",
        )
