from __future__ import annotations

from collections import deque
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal
from uuid import UUID

import asyncpg
import orjson

from kiln.queue.state import JobStatus, assert_transition
from kiln.workflow.conditions import evaluate_condition
from kiln.workflow.validate import SYNC_DAG_ADVANCE_CHILD_LIMIT

_SQL_DIR = Path(__file__).resolve().parent.parent / "store" / "sql"
_LOCK_WORKFLOW_SQL = (_SQL_DIR / "lock_workflow.sql").read_text(encoding="utf-8")
_GET_WORKFLOW_STEP_BY_JOB_SQL = (_SQL_DIR / "get_workflow_step_by_job.sql").read_text(
    encoding="utf-8"
)
_COUNT_STEP_CHILDREN_SQL = (_SQL_DIR / "count_step_children.sql").read_text(encoding="utf-8")
_GET_WORKFLOW_STEP_STATES_SQL = (_SQL_DIR / "get_workflow_step_states.sql").read_text(
    encoding="utf-8"
)
_UPDATE_WORKFLOW_STEP_STATUS_SQL = (_SQL_DIR / "update_workflow_step_status.sql").read_text(
    encoding="utf-8"
)
_UPDATE_WORKFLOW_STATUS_SQL = (_SQL_DIR / "update_workflow_status.sql").read_text(encoding="utf-8")
_MARK_WORKFLOW_NEEDS_ADVANCE_SQL = (_SQL_DIR / "mark_workflow_needs_advance.sql").read_text(
    encoding="utf-8"
)
_PROMOTE_BLOCKED_JOB_SQL = (_SQL_DIR / "promote_blocked_job.sql").read_text(encoding="utf-8")
_SKIP_BLOCKED_JOB_SQL = (_SQL_DIR / "skip_blocked_job.sql").read_text(encoding="utf-8")

_STEP_TERMINAL_STATUSES: frozenset[str] = frozenset(
    {"succeeded", "failed", "skipped", "cancelled"}
)
_WF_TERMINAL_STATUSES: frozenset[str] = frozenset({"succeeded", "failed", "cancelled"})


@dataclass(slots=True)
class _StepNode:
    step_key: str
    status: str
    job_id: UUID | None
    queue: str
    depends_on: list[str]
    continue_on_failure: bool
    condition: dict[str, Any] | None


def _decode_json_field(value: Any) -> Any:
    if isinstance(value, (str, bytes)):
        return orjson.loads(value)
    return value


async def advance_workflow(
    conn: asyncpg.Connection,
    *,
    org_id: UUID,
    workflow_id: UUID,
    seed_step_keys: list[str] | None = None,
    clear_needs_advance: bool = False,
) -> list[tuple[UUID, str]]:
    """Advance eligible blocked workflow steps within an active DB transaction."""
    locked = await conn.fetchrow(_LOCK_WORKFLOW_SQL, org_id, workflow_id)
    if locked is None:
        return []

    wf_status = str(locked["status"])
    if wf_status in _WF_TERMINAL_STATUSES:
        if clear_needs_advance and bool(locked["needs_advance"]):
            await conn.execute(
                _UPDATE_WORKFLOW_STATUS_SQL,
                org_id,
                workflow_id,
                wf_status,
                False,
            )
        return []

    rows = await conn.fetch(_GET_WORKFLOW_STEP_STATES_SQL, org_id, workflow_id)
    if not rows:
        return []

    nodes: dict[str, _StepNode] = {}
    children_by_parent: dict[str, list[str]] = {}
    context: dict[str, dict[str, Any]] = {}

    for row in rows:
        step_key = str(row["step_key"])
        status = str(row["status"])
        depends_on = [str(dep) for dep in (row["depends_on"] or ())]
        raw_condition = _decode_json_field(row["condition"])
        condition = raw_condition if isinstance(raw_condition, dict) else None
        result_val = _decode_json_field(row["result"])

        nodes[step_key] = _StepNode(
            step_key=step_key,
            status=status,
            job_id=row["job_id"],
            queue=str(row["queue"]),
            depends_on=depends_on,
            continue_on_failure=bool(row["continue_on_failure"]),
            condition=condition,
        )
        children_by_parent.setdefault(step_key, [])
        for parent_key in depends_on:
            children_by_parent.setdefault(parent_key, []).append(step_key)

        context[step_key] = {
            "status": status,
            "result": result_val,
            "error": row["last_error"],
        }

    queue: deque[str] = deque()
    enqueued: set[str] = set()

    def _push_children(parent_key: str) -> None:
        for child_key in children_by_parent.get(parent_key, ()):
            if child_key not in enqueued:
                enqueued.add(child_key)
                queue.append(child_key)

    if seed_step_keys is not None:
        for seed in seed_step_keys:
            _push_children(seed)
    else:
        for blocked_node in nodes.values():
            if blocked_node.status != "blocked":
                continue
            if (
                blocked_node.step_key not in enqueued
                and all(
                    dep in nodes and nodes[dep].status in _STEP_TERMINAL_STATUSES
                    for dep in blocked_node.depends_on
                )
            ):
                enqueued.add(blocked_node.step_key)
                queue.append(blocked_node.step_key)

    wake_targets: list[tuple[UUID, str]] = []

    while queue:
        step_key = queue.popleft()
        enqueued.discard(step_key)

        node = nodes.get(step_key)
        if node is None or node.status != "blocked":
            continue

        parents = [nodes[dep] for dep in node.depends_on if dep in nodes]
        if len(parents) != len(node.depends_on) or any(
            parent.status not in _STEP_TERMINAL_STATUSES for parent in parents
        ):
            continue

        should_cancel = any(
            parent.status == "cancelled"
            or (
                parent.status == "failed"
                and not (parent.continue_on_failure or node.continue_on_failure)
            )
            for parent in parents
        )

        if should_cancel:
            await conn.execute(
                _UPDATE_WORKFLOW_STEP_STATUS_SQL,
                org_id,
                workflow_id,
                step_key,
                "cancelled",
            )
            if node.job_id is not None:
                skipped_row = await conn.fetchrow(_SKIP_BLOCKED_JOB_SQL, org_id, node.job_id)
                if skipped_row is not None:
                    assert_transition(
                        JobStatus.BLOCKED,
                        JobStatus(str(skipped_row["status"])),
                    )
            node.status = "cancelled"
            context[step_key]["status"] = "cancelled"
            _push_children(step_key)
            continue

        if not evaluate_condition(node.condition, context):
            await conn.execute(
                _UPDATE_WORKFLOW_STEP_STATUS_SQL,
                org_id,
                workflow_id,
                step_key,
                "skipped",
            )
            if node.job_id is not None:
                skipped_row = await conn.fetchrow(_SKIP_BLOCKED_JOB_SQL, org_id, node.job_id)
                if skipped_row is not None:
                    assert_transition(
                        JobStatus.BLOCKED,
                        JobStatus(str(skipped_row["status"])),
                    )
            node.status = "skipped"
            context[step_key]["status"] = "skipped"
            _push_children(step_key)
            continue

        await conn.execute(
            _UPDATE_WORKFLOW_STEP_STATUS_SQL,
            org_id,
            workflow_id,
            step_key,
            "pending",
        )
        if node.job_id is not None:
            promoted_row = await conn.fetchrow(_PROMOTE_BLOCKED_JOB_SQL, org_id, node.job_id)
            if promoted_row is not None:
                assert_transition(
                    JobStatus.BLOCKED,
                    JobStatus(str(promoted_row["status"])),
                )
        node.status = "pending"
        context[step_key]["status"] = "pending"
        wake_targets.append((org_id, node.queue))

    all_terminal = all(n.status in _STEP_TERMINAL_STATUSES for n in nodes.values())
    if all_terminal:
        has_blocking_failure = any(
            n.status == "failed" and not n.continue_on_failure for n in nodes.values()
        )
        new_wf_status = "failed" if has_blocking_failure else "succeeded"
        await conn.execute(
            _UPDATE_WORKFLOW_STATUS_SQL,
            org_id,
            workflow_id,
            new_wf_status,
            False,
        )
    elif clear_needs_advance:
        await conn.execute(
            _UPDATE_WORKFLOW_STATUS_SQL,
            org_id,
            workflow_id,
            "running",
            False,
        )

    return list(dict.fromkeys(wake_targets))


async def on_workflow_job_terminal(
    conn: asyncpg.Connection,
    *,
    org_id: UUID,
    job_id: UUID,
    workflow_id: UUID,
    step_status: Literal["succeeded", "failed", "cancelled"],
) -> list[tuple[UUID, str]]:
    """Record a step's terminal outcome and either advance synchronously or defer to scheduler."""
    step_row = await conn.fetchrow(_GET_WORKFLOW_STEP_BY_JOB_SQL, org_id, job_id)
    if step_row is None:
        return []

    step_key = str(step_row["step_key"])
    await conn.execute(
        _UPDATE_WORKFLOW_STEP_STATUS_SQL,
        org_id,
        workflow_id,
        step_key,
        step_status,
    )

    child_count = int(
        await conn.fetchval(_COUNT_STEP_CHILDREN_SQL, org_id, workflow_id, step_key) or 0
    )
    if child_count >= SYNC_DAG_ADVANCE_CHILD_LIMIT:
        await conn.execute(_MARK_WORKFLOW_NEEDS_ADVANCE_SQL, org_id, workflow_id)
        return []

    return await advance_workflow(
        conn,
        org_id=org_id,
        workflow_id=workflow_id,
        seed_step_keys=[step_key],
        clear_needs_advance=False,
    )
