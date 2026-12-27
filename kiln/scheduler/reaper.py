from pathlib import Path
from uuid import UUID

import asyncpg
from pydantic import BaseModel

from kiln.observability.metrics import DLQ_ACTIONS_TOTAL, JOBS_COMPLETED_TOTAL
from kiln.queue.retry import compute_backoff_s, resolve_retry_params
from kiln.queue.state import JobStatus, assert_transition
from kiln.queue.wakeup import WakeupBus
from kiln.store.repo_usage import increment_usage_daily
from kiln.workflow.advance import on_workflow_job_terminal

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
    workflow_id: UUID | None = None


async def reap_expired_leases(
    pool: asyncpg.Pool,
    *,
    batch_size: int,
    wakeup: WakeupBus | None = None,
) -> list[ReapedJob]:
    """Reclaim expired leases, close attempts, schedule retry backoff, or dead-letter."""
    wake_targets: list[tuple[UUID, str]] = []
    async with pool.acquire() as conn, conn.transaction():
        rows = await conn.fetch(_REAP_EXPIRED_LEASES_SQL, batch_size)
        reaped: list[ReapedJob] = []
        attempt_closes: list[tuple[UUID, UUID, UUID, str, str]] = []
        backoff_updates: list[tuple[UUID, UUID, float]] = []
        dlq_inserts: list[tuple[UUID, UUID, str, str]] = []
        dead_wf_jobs: list[tuple[UUID, UUID, UUID]] = []
        usage_deltas: dict[UUID, list[int]] = {}

        for row in rows:
            wf_id: UUID | None = row["workflow_id"]
            job = ReapedJob(
                id=row["id"],
                org_id=row["org_id"],
                attempt_id=row["attempt_id"],
                queue=str(row["queue"]),
                status=JobStatus(str(row["status"])),
                workflow_id=wf_id,
            )
            assert_transition(JobStatus.RUNNING, job.status)
            reaped.append(job)

            if job.attempt_id is not None:
                attempt_closes.append(
                    (job.org_id, job.attempt_id, job.id, "lease_expired", "lease expired")
                )

            counts = usage_deltas.setdefault(job.org_id, [0, 0])
            counts[0] += 1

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
                counts[1] += 1
                dlq_inserts.append((job.id, job.org_id, job.queue, "lease expired"))
                if wf_id is not None:
                    dead_wf_jobs.append((job.org_id, job.id, wf_id))

        if attempt_closes:
            await conn.executemany(_CLOSE_JOB_ATTEMPT_SQL, attempt_closes)
        if backoff_updates:
            await conn.executemany(_SET_JOB_BACKOFF_SQL, backoff_updates)
        if dlq_inserts:
            await conn.executemany(_INSERT_DEAD_LETTER_SQL, dlq_inserts)
        for wf_org_id, wf_job_id, wf_id in dead_wf_jobs:
            wake_targets.extend(
                await on_workflow_job_terminal(
                    conn,
                    org_id=wf_org_id,
                    job_id=wf_job_id,
                    workflow_id=wf_id,
                    step_status="failed",
                )
            )
        for delta_org_id in sorted(usage_deltas):
            failed_count, dead_count = usage_deltas[delta_org_id]
            await increment_usage_daily(
                conn,
                delta_org_id,
                jobs_failed=failed_count,
                jobs_dead=dead_count,
            )

    for job in reaped:
        if job.status == JobStatus.DEAD:
            JOBS_COMPLETED_TOTAL.labels(queue=job.queue, outcome="dead").inc()
            DLQ_ACTIONS_TOTAL.labels(action="inserted").inc()
        else:
            JOBS_COMPLETED_TOTAL.labels(queue=job.queue, outcome="lease_expired").inc()

    if wakeup is not None and wake_targets:
        for org_id, queue in dict.fromkeys(wake_targets):
            await wakeup.publish(org_id, queue)

    return reaped
