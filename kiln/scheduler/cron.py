from __future__ import annotations

from datetime import datetime
from pathlib import Path
from typing import Literal
from uuid import UUID

import asyncpg
import structlog
from pydantic import BaseModel

from kiln.queue.state import new_uuid7
from kiln.queue.wakeup import WakeupBus
from kiln.scheduler.cron_expr import cron_idempotency_key, resolve_due_cron_fire

_logger = structlog.get_logger(__name__)

_SQL_DIR = Path(__file__).resolve().parent.parent / "store" / "sql"
_LOCK_DUE_CRONS_SQL = (_SQL_DIR / "lock_due_crons.sql").read_text(encoding="utf-8")
_ENQUEUE_JOB_SQL = (_SQL_DIR / "enqueue_job.sql").read_text(encoding="utf-8")
_ADVANCE_CRON_SCHEDULE_SQL = (_SQL_DIR / "advance_cron_schedule.sql").read_text(encoding="utf-8")


class FiredCron(BaseModel):
    """Record describing one processed due cron schedule tick."""

    cron_id: UUID
    org_id: UUID
    queue: str
    scheduled_at: datetime
    next_run_at: datetime
    enqueued: bool


async def fire_due_crons(
    pool: asyncpg.Pool,
    *,
    batch_size: int,
    wakeup: WakeupBus | None = None,
) -> list[FiredCron]:
    """Process due cron schedules atomically and publish post-commit queue wake-ups."""
    fired: list[FiredCron] = []
    wake_targets: list[tuple[UUID, str]] = []

    async with pool.acquire() as conn, conn.transaction():
        now_utc: datetime = await conn.fetchval("SELECT now()")
        rows = await conn.fetch(_LOCK_DUE_CRONS_SQL, batch_size)

        for row in rows:
            cron_id: UUID = row["id"]
            org_id: UUID = row["org_id"]
            queue = str(row["queue"])
            scheduled_at: datetime = row["next_run_at"]
            policy_raw = str(row["misfire_policy"])
            misfire_policy: Literal["fire_once", "skip"] = (
                "skip" if policy_raw == "skip" else "fire_once"
            )

            try:
                fire_at, next_run_at = resolve_due_cron_fire(
                    str(row["cron_expr"]),
                    str(row["timezone"]),
                    scheduled_at,
                    now_utc,
                    misfire_policy,
                )
            except Exception as exc:
                _logger.warning(
                    "scheduler_cron_eval_failed",
                    cron_id=str(cron_id),
                    org_id=str(org_id),
                    error=str(exc),
                )
                continue

            enqueued = False
            if fire_at is not None:
                job_id = new_uuid7()
                idem_key = cron_idempotency_key(cron_id, fire_at)
                payload_meta = {
                    "cron_id": str(cron_id),
                    "cron_name": str(row["name"]),
                    "scheduled_at": fire_at.isoformat(),
                }
                inserted = await conn.fetchrow(
                    _ENQUEUE_JOB_SQL,
                    job_id,
                    org_id,
                    queue,
                    int(row["priority"]),
                    row["payload"],
                    idem_key,
                    None,
                    int(row["max_attempts"]),
                    int(row["timeout_s"]),
                    payload_meta,
                    row["retry_base_s"],
                    row["retry_cap_s"],
                )
                if inserted is not None:
                    enqueued = True
                    wake_targets.append((org_id, queue))

            await conn.execute(
                _ADVANCE_CRON_SCHEDULE_SQL,
                org_id,
                cron_id,
                next_run_at,
                fire_at,
            )
            fired.append(
                FiredCron(
                    cron_id=cron_id,
                    org_id=org_id,
                    queue=queue,
                    scheduled_at=scheduled_at,
                    next_run_at=next_run_at,
                    enqueued=enqueued,
                )
            )

    if wakeup is not None and wake_targets:
        for org_id, queue in dict.fromkeys(wake_targets):
            await wakeup.publish(org_id, queue)

    return fired
