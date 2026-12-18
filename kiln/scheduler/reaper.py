from pathlib import Path
from uuid import UUID

import asyncpg
from pydantic import BaseModel

from kiln.queue.state import JobStatus, assert_transition

_SQL_DIR = Path(__file__).resolve().parent.parent / "store" / "sql"
_REAP_EXPIRED_LEASES_SQL = (_SQL_DIR / "reap_expired_leases.sql").read_text(encoding="utf-8")
_CLOSE_JOB_ATTEMPT_SQL = (_SQL_DIR / "close_job_attempt.sql").read_text(encoding="utf-8")


class ReapedJob(BaseModel):
    """Job transitioned from an expired running lease to `scheduled` or `dead`."""

    id: UUID
    org_id: UUID
    attempt_id: UUID | None
    queue: str
    status: JobStatus


async def reap_expired_leases(
    pool: asyncpg.Pool,
    *,
    batch_size: int,
) -> list[ReapedJob]:
    """Reclaim expired running job leases and close their corresponding attempt rows."""
    async with pool.acquire() as conn, conn.transaction():
        rows = await conn.fetch(_REAP_EXPIRED_LEASES_SQL, batch_size)
        reaped: list[ReapedJob] = []
        attempt_closes: list[tuple[UUID, UUID, UUID, str, str]] = []

        for row in rows:
            job = ReapedJob.model_validate(dict(row))
            assert_transition(JobStatus.RUNNING, job.status)
            reaped.append(job)
            if job.attempt_id is not None:
                attempt_closes.append(
                    (job.org_id, job.attempt_id, job.id, "lease_expired", "lease expired")
                )

        if attempt_closes:
            await conn.executemany(_CLOSE_JOB_ATTEMPT_SQL, attempt_closes)

    return reaped
