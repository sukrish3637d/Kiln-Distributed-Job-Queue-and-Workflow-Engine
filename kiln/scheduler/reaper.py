from pathlib import Path
from uuid import UUID

import asyncpg
from pydantic import BaseModel

from kiln.queue.retry import compute_backoff_s, resolve_retry_params
from kiln.queue.state import JobStatus, assert_transition

_SQL_DIR = Path(__file__).resolve().parent.parent / "store" / "sql"
_REAP_EXPIRED_LEASES_SQL = (_SQL_DIR / "reap_expired_leases.sql").read_text(encoding="utf-8")
_CLOSE_JOB_ATTEMPT_SQL = (_SQL_DIR / "close_job_attempt.sql").read_text(encoding="utf-8")
_SET_JOB_BACKOFF_SQL = (_SQL_DIR / "set_job_backoff.sql").read_text(encoding="utf-8")
_INSERT_DEAD_LETTER_SQL = (_SQL_DIR / "insert_dead_letter.sql").read_text(encoding="utf-8")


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
    """Reclaim expired leases, close attempts, schedule retry backoff, or dead-letter."""
    async with pool.acquire() as conn, conn.transaction():
        rows = await conn.fetch(_REAP_EXPIRED_LEASES_SQL, batch_size)
        reaped: list[ReapedJob] = []
        attempt_closes: list[tuple[UUID, UUID, UUID, str, str]] = []
        backoff_updates: list[tuple[UUID, UUID, float]] = []
        dlq_inserts: list[tuple[UUID, UUID, str, str]] = []

        for row in rows:
            job = ReapedJob(
                id=row["id"],
                org_id=row["org_id"],
                attempt_id=row["attempt_id"],
                queue=str(row["queue"]),
                status=JobStatus(str(row["status"])),
            )
            assert_transition(JobStatus.RUNNING, job.status)
            reaped.append(job)

            if job.attempt_id is not None:
                attempt_closes.append(
                    (job.org_id, job.attempt_id, job.id, "lease_expired", "lease expired")
                )

            if job.status == JobStatus.SCHEDULED:
                base_s, cap_s = resolve_retry_params(
                    job_base_s=row["job_base_s"],
                    job_cap_s=row["job_cap_s"],
                    queue_base_s=row["queue_base_s"],
                    queue_cap_s=row["queue_cap_s"],
                )
                backoff_s = compute_backoff_s(
                    int(row["attempts"]),
                    base_s=base_s,
                    cap_s=cap_s,
                )
                backoff_updates.append((job.org_id, job.id, backoff_s))
            elif job.status == JobStatus.DEAD:
                dlq_inserts.append((job.id, job.org_id, job.queue, "lease expired"))

        if attempt_closes:
            await conn.executemany(_CLOSE_JOB_ATTEMPT_SQL, attempt_closes)
        if backoff_updates:
            await conn.executemany(_SET_JOB_BACKOFF_SQL, backoff_updates)
        if dlq_inserts:
            await conn.executemany(_INSERT_DEAD_LETTER_SQL, dlq_inserts)

    return reaped
