from __future__ import annotations

from pathlib import Path
from uuid import UUID

import asyncpg

from kiln.queue.wakeup import WakeupBus
from kiln.workflow.advance import advance_workflow

_SQL_DIR = Path(__file__).resolve().parent.parent / "store" / "sql"
_LOCK_WORKFLOWS_NEEDING_ADVANCE_SQL = (
    _SQL_DIR / "lock_workflows_needing_advance.sql"
).read_text(encoding="utf-8")


async def advance_pending_workflows(
    pool: asyncpg.Pool,
    *,
    batch_size: int,
    wakeup: WakeupBus | None = None,
) -> int:
    """Advance wide workflows flagged `needs_advance = TRUE` and emit post-commit wake-ups."""
    wake_targets: list[tuple[UUID, str]] = []
    advanced_count = 0

    async with pool.acquire() as conn, conn.transaction():
        rows = await conn.fetch(_LOCK_WORKFLOWS_NEEDING_ADVANCE_SQL, batch_size)
        for row in rows:
            wf_wake = await advance_workflow(
                conn,
                org_id=row["org_id"],
                workflow_id=row["id"],
                seed_step_keys=None,
                clear_needs_advance=True,
            )
            wake_targets.extend(wf_wake)
            advanced_count += 1

    if wakeup is not None and wake_targets:
        for org_id, queue in dict.fromkeys(wake_targets):
            await wakeup.publish(org_id, queue)

    return advanced_count
