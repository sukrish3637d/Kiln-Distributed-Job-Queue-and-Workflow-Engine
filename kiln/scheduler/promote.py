from pathlib import Path
from uuid import UUID

import asyncpg
from pydantic import BaseModel

from kiln.queue.state import JobStatus, assert_transition
from kiln.queue.wakeup import WakeupBus

_SQL_DIR = Path(__file__).resolve().parent.parent / "store" / "sql"
_PROMOTE_DUE_JOBS_SQL = (_SQL_DIR / "promote_due_jobs.sql").read_text(encoding="utf-8")


class PromotedJob(BaseModel):
    """Scheduled job promoted to `pending` when `run_at <= now()`."""

    id: UUID
    org_id: UUID
    queue: str
    status: JobStatus


async def promote_due_jobs(
    pool: asyncpg.Pool,
    *,
    batch_size: int,
    wakeup: WakeupBus | None = None,
) -> list[PromotedJob]:
    """Promote due scheduled jobs to `pending` and publish post-commit wake-ups."""
    async with pool.acquire() as conn, conn.transaction():
        rows = await conn.fetch(_PROMOTE_DUE_JOBS_SQL, batch_size)
        promoted: list[PromotedJob] = []
        for row in rows:
            job = PromotedJob.model_validate(dict(row))
            assert_transition(JobStatus.SCHEDULED, job.status)
            promoted.append(job)

    if wakeup is not None and promoted:
        distinct_targets = dict.fromkeys((job.org_id, job.queue) for job in promoted)
        for org_id, queue in distinct_targets:
            await wakeup.publish(org_id, queue)

    return promoted
