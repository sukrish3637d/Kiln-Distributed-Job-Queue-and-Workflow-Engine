from __future__ import annotations

from collections import deque
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal
from uuid import UUID

import asyncpg
import orjson

from kiln.queue.state import JobStatus, assert_transition
from kiln.workflow.conditions import evaluate_condition, extract_condition_step_refs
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
_GET_STEP_CHILDREN_WITH_JOBS_SQL = (_SQL_DIR / "get_step_children_with_jobs.sql").read_text(
    encoding="utf-8"
)
_GET_WORKFLOW_STEPS_BY_KEYS_SQL = (_SQL_DIR / "get_workflow_steps_by_keys.sql").read_text(
    encoding="utf-8"
)
_GET_WORKFLOW_ROLLUP_STATS_SQL = (_SQL_DIR / "get_workflow_rollup_stats.sql").read_text(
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


def _ingest_step_rows(
    rows: list[asyncpg.Record],
    nodes: dict[str, _StepNode],
    context: dict[str, dict[str, Any]],
) -> list[_StepNode]:
    ingested: list[_StepNode] = []
    for row in rows:
        step_key = str(row["step_key"])
        existing = nodes.get(step_key)
        if existing is not None:
            ingested.append(existing)
            continue

        status = str(row["status"])
        depends_on = [str(dep) for dep in (row["depends_on"] or ())]
        raw_condition = _decode_json_field(row["condition"])
        condition = raw_condition if isinstance(raw_condition, dict) else None
        result_val = _decode_json_field(row["result"])

        node = _StepNode(
            step_key=step_key,
            status=status,
            job_id=row["job_id"],
            queue=str(row["queue"]),
            depends_on=depends_on,
            continue_on_failure=bool(row["continue_on_failure"]),
            condition=condition,
        )
        nodes[step_key] = node
        context[step_key] = {
            "status": status,
            "result": result_val,
            "error": row["last_error"],
        }
        ingested.append(node)
    return ingested


async def _apply_wave_updates(
    conn: asyncpg.Connection,
    *,
    org_id: UUID,
    workflow_id: UUID,
    candidates: list[_StepNode],
    nodes: dict[str, _StepNode],
    context: dict[str, dict[str, Any]],
    wake_targets: list[tuple[UUID, str]],
) -> list[str]:
    step_updates: list[tuple[UUID, UUID, str, str]] = []
    skip_job_params: list[tuple[UUID, UUID]] = []
    promote_job_params: list[tuple[UUID, UUID]] = []
    next_frontier: list[str] = []

    for node in candidates:
        if node.status != "blocked":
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
            step_updates.append((org_id, workflow_id, node.step_key, "cancelled"))
            if node.job_id is not None:
                assert_transition(JobStatus.BLOCKED, JobStatus.CANCELLED)
                skip_job_params.append((org_id, node.job_id))
            node.status = "cancelled"
            context[node.step_key]["status"] = "cancelled"
            next_frontier.append(node.step_key)
            continue

        if not evaluate_condition(node.condition, context):
            step_updates.append((org_id, workflow_id, node.step_key, "skipped"))
            if node.job_id is not None:
                assert_transition(JobStatus.BLOCKED, JobStatus.CANCELLED)
                skip_job_params.append((org_id, node.job_id))
            node.status = "skipped"
            context[node.step_key]["status"] = "skipped"
            next_frontier.append(node.step_key)
            continue

        step_updates.append((org_id, workflow_id, node.step_key, "pending"))
        if node.job_id is not None:
            assert_transition(JobStatus.BLOCKED, JobStatus.PENDING)
            promote_job_params.append((org_id, node.job_id))
        node.status = "pending"
        context[node.step_key]["status"] = "pending"
        wake_targets.append((org_id, node.queue))

    if step_updates:
        await conn.executemany(_UPDATE_WORKFLOW_STEP_STATUS_SQL, step_updates)
    if skip_job_params:
        await conn.executemany(_SKIP_BLOCKED_JOB_SQL, skip_job_params)
    if promote_job_params:
        await conn.executemany(_PROMOTE_BLOCKED_JOB_SQL, promote_job_params)

    return next_frontier


async def _advance_incremental(
    conn: asyncpg.Connection,
    *,
    org_id: UUID,
    workflow_id: UUID,
    seed_step_keys: list[str],
    clear_needs_advance: bool,
) -> list[tuple[UUID, str]]:
    nodes: dict[str, _StepNode] = {}
    context: dict[str, dict[str, Any]] = {}
    wake_targets: list[tuple[UUID, str]] = []

    frontier = list(dict.fromkeys(seed_step_keys))
    while frontier:
        candidate_map: dict[str, _StepNode] = {}
        for parent_key in frontier:
            child_rows = await conn.fetch(
                _GET_STEP_CHILDREN_WITH_JOBS_SQL,
                org_id,
                workflow_id,
                parent_key,
            )
            for child_node in _ingest_step_rows(child_rows, nodes, context):
                candidate_map[child_node.step_key] = child_node

        candidates = [c for c in candidate_map.values() if c.status == "blocked"]
        if not candidates:
            break

        needed_keys: set[str] = set()
        for child_node in candidates:
            for dep in child_node.depends_on:
                if dep not in nodes:
                    needed_keys.add(dep)
            if child_node.condition is not None:
                for cond_ref in extract_condition_step_refs(child_node.condition):
                    if cond_ref not in nodes:
                        needed_keys.add(cond_ref)

        if needed_keys:
            dep_rows = await conn.fetch(
                _GET_WORKFLOW_STEPS_BY_KEYS_SQL,
                org_id,
                workflow_id,
                sorted(needed_keys),
            )
            _ingest_step_rows(dep_rows, nodes, context)

        frontier = await _apply_wave_updates(
            conn,
            org_id=org_id,
            workflow_id=workflow_id,
            candidates=candidates,
            nodes=nodes,
            context=context,
            wake_targets=wake_targets,
        )

    rollup = await conn.fetchrow(_GET_WORKFLOW_ROLLUP_STATS_SQL, org_id, workflow_id)
    if rollup is not None and int(rollup["remaining_count"]) == 0:
        new_wf_status = "failed" if bool(rollup["has_fatal_failure"]) else "succeeded"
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


async def _advance_full(
    conn: asyncpg.Connection,
    *,
    org_id: UUID,
    workflow_id: UUID,
    clear_needs_advance: bool,
) -> list[tuple[UUID, str]]:
    rows = await conn.fetch(_GET_WORKFLOW_STEP_STATES_SQL, org_id, workflow_id)
    if not rows:
        return []

    nodes: dict[str, _StepNode] = {}
    context: dict[str, dict[str, Any]] = {}
    _ingest_step_rows(rows, nodes, context)

    children_by_parent: dict[str, list[str]] = {}
    for node in nodes.values():
        children_by_parent.setdefault(node.step_key, [])
        for parent_key in node.depends_on:
            children_by_parent.setdefault(parent_key, []).append(node.step_key)

    queue: deque[str] = deque()
    enqueued: set[str] = set()
    for blocked_node in nodes.values():
        if blocked_node.status != "blocked":
            continue
        if all(
            dep in nodes and nodes[dep].status in _STEP_TERMINAL_STATUSES
            for dep in blocked_node.depends_on
        ):
            enqueued.add(blocked_node.step_key)
            queue.append(blocked_node.step_key)

    wake_targets: list[tuple[UUID, str]] = []
    while queue:
        wave: list[_StepNode] = []
        while queue:
            key = queue.popleft()
            enqueued.discard(key)
            cand = nodes.get(key)
            if cand is not None:
                wave.append(cand)
        next_parents = await _apply_wave_updates(
            conn,
            org_id=org_id,
            workflow_id=workflow_id,
            candidates=wave,
            nodes=nodes,
            context=context,
            wake_targets=wake_targets,
        )
        for parent_key in next_parents:
            for child_key in children_by_parent.get(parent_key, ()):
                if child_key not in enqueued:
                    enqueued.add(child_key)
                    queue.append(child_key)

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

    if seed_step_keys is not None:
        return await _advance_incremental(
            conn,
            org_id=org_id,
            workflow_id=workflow_id,
            seed_step_keys=seed_step_keys,
            clear_needs_advance=clear_needs_advance,
        )

    return await _advance_full(
        conn,
        org_id=org_id,
        workflow_id=workflow_id,
        clear_needs_advance=clear_needs_advance,
    )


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
