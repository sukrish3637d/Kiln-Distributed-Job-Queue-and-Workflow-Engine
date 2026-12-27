from __future__ import annotations

from datetime import datetime
from pathlib import Path
from typing import Any, Literal
from uuid import UUID

import asyncpg
from pydantic import BaseModel, ConfigDict

from kiln.queue.state import JobStatus, assert_transition, new_uuid7
from kiln.store.repo_usage import increment_usage_daily
from kiln.workflow.validate import ValidatedWorkflow

_SQL_DIR = Path(__file__).resolve().parent / "sql"
_INSERT_WORKFLOW_SQL = (_SQL_DIR / "insert_workflow.sql").read_text(encoding="utf-8")
_INSERT_WORKFLOW_JOB_SQL = (_SQL_DIR / "insert_workflow_job.sql").read_text(encoding="utf-8")
_INSERT_WORKFLOW_STEP_SQL = (_SQL_DIR / "insert_workflow_step.sql").read_text(encoding="utf-8")
_GET_WORKFLOW_SQL = (_SQL_DIR / "get_workflow.sql").read_text(encoding="utf-8")
_LIST_WORKFLOWS_SQL = (_SQL_DIR / "list_workflows.sql").read_text(encoding="utf-8")
_GET_WORKFLOW_STEPS_SQL = (_SQL_DIR / "get_workflow_steps.sql").read_text(encoding="utf-8")
_LOCK_WORKFLOW_SQL = (_SQL_DIR / "lock_workflow.sql").read_text(encoding="utf-8")
_CANCEL_WORKFLOW_ROW_SQL = (_SQL_DIR / "cancel_workflow_row.sql").read_text(encoding="utf-8")
_CANCEL_WORKFLOW_JOBS_SQL = (_SQL_DIR / "cancel_workflow_jobs.sql").read_text(encoding="utf-8")
_CANCEL_WORKFLOW_STEPS_SQL = (_SQL_DIR / "cancel_workflow_steps.sql").read_text(encoding="utf-8")

WorkflowStatusLiteral = Literal["pending", "running", "succeeded", "failed", "cancelled"]
WorkflowStepStatusLiteral = Literal[
    "blocked", "pending", "running", "succeeded", "failed", "skipped", "cancelled"
]


class WorkflowRecord(BaseModel):
    """Database record for a DAG workflow."""

    model_config = ConfigDict(frozen=True)

    id: UUID
    org_id: UUID
    name: str
    status: WorkflowStatusLiteral
    definition: dict[str, Any]
    total_steps: int
    needs_advance: bool
    created_at: datetime
    updated_at: datetime
    finished_at: datetime | None = None


class WorkflowStepRecord(BaseModel):
    """Database record for a DAG workflow step."""

    model_config = ConfigDict(frozen=True)

    workflow_id: UUID
    org_id: UUID
    step_key: str
    job_id: UUID | None = None
    queue: str
    depends_on: list[str]
    continue_on_failure: bool
    condition: dict[str, Any] | None = None
    status: WorkflowStepStatusLiteral


class CancelWorkflowResult(BaseModel):
    """Outcome of cancelling a workflow."""

    model_config = ConfigDict(frozen=True)

    workflow: WorkflowRecord | None = None
    outcome: Literal["cancelled", "not_found", "already_cancelled", "not_cancellable"]


class WorkflowRepository:
    """Async repository for tenant-scoped DAG workflow submission, lookup, and cancellation."""

    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool

    async def submit_workflow(
        self,
        *,
        org_id: UUID,
        validated: ValidatedWorkflow,
        payload_meta: dict[str, Any] | None = None,
    ) -> tuple[WorkflowRecord, list[WorkflowStepRecord], list[str]]:
        """Insert a validated workflow, all step jobs, and all step edges in one transaction."""
        workflow_id = new_uuid7()
        definition = validated.definition
        wf_status: WorkflowStatusLiteral = "running" if validated.root_steps else "pending"
        definition_json = definition.model_dump(mode="json")
        job_meta = dict(payload_meta) if payload_meta is not None else {}

        steps_by_key = {step.key: step for step in definition.steps}
        root_set = set(validated.root_steps)

        job_params: list[tuple[Any, ...]] = []
        step_params: list[tuple[Any, ...]] = []
        step_records: list[WorkflowStepRecord] = []
        root_queues: list[str] = []
        seen_root_queues: set[str] = set()

        for step_key in validated.topo_order:
            step = steps_by_key[step_key]
            job_id = new_uuid7()
            is_root = step.key in root_set
            initial_job_status = JobStatus.PENDING.value if is_root else JobStatus.BLOCKED.value
            initial_step_status: WorkflowStepStatusLiteral = "pending" if is_root else "blocked"

            if is_root and step.queue not in seen_root_queues:
                seen_root_queues.add(step.queue)
                root_queues.append(step.queue)

            job_params.append(
                (
                    job_id,
                    org_id,
                    step.queue,
                    initial_job_status,
                    step.priority,
                    step.payload,
                    step.max_attempts,
                    step.timeout_s,
                    step.retry_base_s,
                    step.retry_cap_s,
                    workflow_id,
                    step.key,
                    job_meta,
                )
            )
            step_params.append(
                (
                    workflow_id,
                    org_id,
                    step.key,
                    job_id,
                    step.queue,
                    list(step.depends_on),
                    step.continue_on_failure,
                    step.condition,
                    initial_step_status,
                )
            )
            step_records.append(
                WorkflowStepRecord(
                    workflow_id=workflow_id,
                    org_id=org_id,
                    step_key=step.key,
                    job_id=job_id,
                    queue=step.queue,
                    depends_on=list(step.depends_on),
                    continue_on_failure=step.continue_on_failure,
                    condition=step.condition,
                    status=initial_step_status,
                )
            )

        async with self._pool.acquire() as conn, conn.transaction():
            wf_row = await conn.fetchrow(
                _INSERT_WORKFLOW_SQL,
                workflow_id,
                org_id,
                definition.name,
                wf_status,
                definition_json,
                len(definition.steps),
            )
            if wf_row is None:
                raise RuntimeError("insert_workflow returned no row.")
            await conn.executemany(_INSERT_WORKFLOW_JOB_SQL, job_params)
            await conn.executemany(_INSERT_WORKFLOW_STEP_SQL, step_params)

        return (
            WorkflowRecord.model_validate(dict(wf_row)),
            step_records,
            root_queues,
        )

    async def get_workflow(self, org_id: UUID, workflow_id: UUID) -> WorkflowRecord | None:
        """Fetch a single workflow scoped to `org_id`."""
        async with self._pool.acquire() as conn:
            row = await conn.fetchrow(_GET_WORKFLOW_SQL, org_id, workflow_id)
        if row is None:
            return None
        return WorkflowRecord.model_validate(dict(row))

    async def get_workflow_steps(
        self,
        org_id: UUID,
        workflow_id: UUID,
    ) -> list[WorkflowStepRecord]:
        """Fetch all steps of a workflow scoped to `org_id`, ordered by `step_key`."""
        async with self._pool.acquire() as conn:
            rows = await conn.fetch(_GET_WORKFLOW_STEPS_SQL, org_id, workflow_id)
        return [WorkflowStepRecord.model_validate(dict(row)) for row in rows]

    async def list_workflows(
        self,
        org_id: UUID,
        *,
        status: WorkflowStatusLiteral | None = None,
        cursor_created_at: datetime | None = None,
        cursor_id: UUID | None = None,
        limit: int = 50,
    ) -> list[WorkflowRecord]:
        """List workflows scoped to `org_id` using keyset cursor pagination."""
        async with self._pool.acquire() as conn:
            rows = await conn.fetch(
                _LIST_WORKFLOWS_SQL,
                org_id,
                status,
                cursor_created_at,
                cursor_id,
                limit,
            )
        return [WorkflowRecord.model_validate(dict(row)) for row in rows]

    async def cancel_workflow(self, org_id: UUID, workflow_id: UUID) -> CancelWorkflowResult:
        """Atomically cancel an active workflow, retrying once on deadlock."""
        try:
            return await self._cancel_workflow_once(org_id, workflow_id)
        except asyncpg.DeadlockDetectedError:
            return await self._cancel_workflow_once(org_id, workflow_id)

    async def _cancel_workflow_once(
        self,
        org_id: UUID,
        workflow_id: UUID,
    ) -> CancelWorkflowResult:
        async with self._pool.acquire() as conn, conn.transaction():
            locked = await conn.fetchrow(_LOCK_WORKFLOW_SQL, org_id, workflow_id)
            if locked is None:
                return CancelWorkflowResult(outcome="not_found")

            current_status = str(locked["status"])
            if current_status == "cancelled":
                wf_row = await conn.fetchrow(_GET_WORKFLOW_SQL, org_id, workflow_id)
                return CancelWorkflowResult(
                    workflow=WorkflowRecord.model_validate(dict(wf_row))
                    if wf_row is not None
                    else None,
                    outcome="already_cancelled",
                )
            if current_status in ("succeeded", "failed"):
                wf_row = await conn.fetchrow(_GET_WORKFLOW_SQL, org_id, workflow_id)
                return CancelWorkflowResult(
                    workflow=WorkflowRecord.model_validate(dict(wf_row))
                    if wf_row is not None
                    else None,
                    outcome="not_cancellable",
                )

            wf_row = await conn.fetchrow(_CANCEL_WORKFLOW_ROW_SQL, org_id, workflow_id)
            if wf_row is None:
                raise RuntimeError("cancel_workflow_row returned no row for locked workflow.")

            cancelled_jobs = await conn.fetch(_CANCEL_WORKFLOW_JOBS_SQL, org_id, workflow_id)
            cancelled_now = 0
            for job_row in cancelled_jobs:
                if str(job_row["status"]) == JobStatus.CANCELLED.value:
                    assert_transition(JobStatus.PENDING, JobStatus.CANCELLED)
                    cancelled_now += 1

            await conn.execute(_CANCEL_WORKFLOW_STEPS_SQL, org_id, workflow_id)
            if cancelled_now > 0:
                await increment_usage_daily(conn, org_id, jobs_cancelled=cancelled_now)

        return CancelWorkflowResult(
            workflow=WorkflowRecord.model_validate(dict(wf_row)),
            outcome="cancelled",
        )
