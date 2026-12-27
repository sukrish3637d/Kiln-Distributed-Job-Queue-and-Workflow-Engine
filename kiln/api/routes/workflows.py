from collections import Counter
from datetime import datetime
from typing import Annotated, Any
from uuid import UUID

import orjson
from fastapi import APIRouter, Depends, Query, Request, status
from pydantic import ValidationError

from kiln.api.deps import (
    enforce_job_quotas,
    get_audit_repo,
    get_settings,
    get_usage_repo,
    get_wakeup,
    get_workflow_repo,
    require_roles,
)
from kiln.api.errors import ProblemDetailError
from kiln.api.pagination import decode_cursor, encode_cursor
from kiln.api.schemas import WorkflowListResponse, WorkflowResponse, WorkflowStatus
from kiln.auth.keys import AuthContext, Role
from kiln.config import Settings
from kiln.observability.metrics import JOBS_ENQUEUED_TOTAL
from kiln.observability.tracing import inject_trace_meta
from kiln.queue.wakeup import WakeupBus
from kiln.store.repo_audit import AuditRepository
from kiln.store.repo_usage import UsageRepository
from kiln.store.repo_workflows import WorkflowRepository
from kiln.workflow.conditions import ConditionError
from kiln.workflow.validate import WorkflowValidationError, validate_workflow_definition

router = APIRouter(prefix="/v1/workflows", tags=["workflows"])


@router.post(
    "",
    status_code=status.HTTP_201_CREATED,
    response_model=WorkflowResponse,
)
async def submit_workflow(
    request: Request,
    body: dict[str, Any],
    auth: Annotated[AuthContext, Depends(require_roles(Role.ADMIN, Role.DEVELOPER))],
    settings: Annotated[Settings, Depends(get_settings)],
    workflow_repo: Annotated[WorkflowRepository, Depends(get_workflow_repo)],
    usage_repo: Annotated[UsageRepository, Depends(get_usage_repo)],
    audit_repo: Annotated[AuditRepository, Depends(get_audit_repo)],
    wakeup: Annotated[WakeupBus | None, Depends(get_wakeup)],
) -> WorkflowResponse:
    """Validate and submit a DAG workflow atomically."""
    raw_steps = body.get("steps")
    if isinstance(raw_steps, list):
        for raw_step in raw_steps:
            if isinstance(raw_step, dict) and "payload" in raw_step:
                try:
                    payload_bytes = len(orjson.dumps(raw_step["payload"]))
                except TypeError as exc:
                    raise ProblemDetailError(
                        status_code=400,
                        title="Invalid workflow definition",
                        detail=f"Step payload is not JSON-serializable: {exc}",
                        error_type="https://kiln.dev/problems/invalid-workflow",
                    ) from exc
                if payload_bytes > settings.max_payload_bytes:
                    raise ProblemDetailError(
                        status_code=413,
                        title="Payload Too Large",
                        detail=(
                            f"Serialized step payload size ({payload_bytes} bytes) exceeds "
                            f"limit of {settings.max_payload_bytes} bytes."
                        ),
                        error_type="https://kiln.dev/problems/payload-too-large",
                    )

    try:
        validated = validate_workflow_definition(body)
    except (WorkflowValidationError, ConditionError, ValidationError) as exc:
        raise ProblemDetailError(
            status_code=400,
            title="Invalid workflow definition",
            detail=str(exc),
            error_type="https://kiln.dev/problems/invalid-workflow",
        ) from exc

    for step in validated.definition.steps:
        payload_bytes = len(orjson.dumps(step.payload))
        if payload_bytes > settings.max_payload_bytes:
            raise ProblemDetailError(
                status_code=413,
                title="Payload Too Large",
                detail=(
                    f"Step '{step.key}' serialized payload size ({payload_bytes} bytes) "
                    f"exceeds limit of {settings.max_payload_bytes} bytes."
                ),
                error_type="https://kiln.dev/problems/payload-too-large",
            )

    await enforce_job_quotas(
        request,
        auth.org_id,
        usage_repo,
        count=len(validated.definition.steps),
    )

    traced_meta = inject_trace_meta()
    workflow, steps, root_queues = await workflow_repo.submit_workflow(
        org_id=auth.org_id,
        validated=validated,
        payload_meta=traced_meta,
    )
    for queue_name, step_count in Counter(s.queue for s in validated.definition.steps).items():
        JOBS_ENQUEUED_TOTAL.labels(queue=queue_name, replayed="false").inc(step_count)
    await usage_repo.increment_daily(auth.org_id, jobs_enqueued=workflow.total_steps)
    await audit_repo.record(
        org_id=auth.org_id,
        actor_key_id=auth.key_id,
        actor_role=auth.role.value,
        action="workflow.submitted",
        resource_type="workflow",
        resource_id=str(workflow.id),
        metadata={"name": workflow.name, "total_steps": workflow.total_steps},
    )

    if wakeup is not None:
        for queue in dict.fromkeys(root_queues):
            await wakeup.publish(auth.org_id, queue)

    return WorkflowResponse.from_record(workflow, steps=steps)


@router.get("", response_model=WorkflowListResponse)
async def list_workflows(
    auth: Annotated[AuthContext, Depends(require_roles(Role.ADMIN, Role.DEVELOPER, Role.VIEWER))],
    workflow_repo: Annotated[WorkflowRepository, Depends(get_workflow_repo)],
    wf_status: Annotated[WorkflowStatus | None, Query(alias="status")] = None,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    cursor: str | None = None,
) -> WorkflowListResponse:
    """List workflows within the caller's organization with keyset cursor pagination."""
    cursor_created_at: datetime | None = None
    cursor_id: UUID | None = None
    if cursor is not None:
        cursor_created_at, cursor_id = decode_cursor(cursor)

    rows = await workflow_repo.list_workflows(
        org_id=auth.org_id,
        status=wf_status,
        cursor_created_at=cursor_created_at,
        cursor_id=cursor_id,
        limit=limit + 1,
    )
    has_more = len(rows) > limit
    page_rows = rows[:limit]
    next_cursor = (
        encode_cursor(page_rows[-1].created_at, page_rows[-1].id)
        if has_more and page_rows
        else None
    )
    return WorkflowListResponse(
        items=[WorkflowResponse.from_record(row) for row in page_rows],
        next_cursor=next_cursor,
    )


@router.get("/{workflow_id}", response_model=WorkflowResponse)
async def get_workflow(
    workflow_id: UUID,
    auth: Annotated[AuthContext, Depends(require_roles(Role.ADMIN, Role.DEVELOPER, Role.VIEWER))],
    workflow_repo: Annotated[WorkflowRepository, Depends(get_workflow_repo)],
) -> WorkflowResponse:
    """Fetch a workflow and all its step states within the caller's organization."""
    workflow = await workflow_repo.get_workflow(auth.org_id, workflow_id)
    if workflow is None:
        raise ProblemDetailError(
            status_code=404,
            title="Not Found",
            detail=f"Workflow '{workflow_id}' was not found.",
        )
    steps = await workflow_repo.get_workflow_steps(auth.org_id, workflow_id)
    return WorkflowResponse.from_record(workflow, steps=steps)


@router.post("/{workflow_id}:cancel", response_model=WorkflowResponse)
async def cancel_workflow(
    workflow_id: UUID,
    auth: Annotated[AuthContext, Depends(require_roles(Role.ADMIN, Role.DEVELOPER))],
    workflow_repo: Annotated[WorkflowRepository, Depends(get_workflow_repo)],
    audit_repo: Annotated[AuditRepository, Depends(get_audit_repo)],
) -> WorkflowResponse:
    """Cancel an active workflow and all queued/running steps."""
    result = await workflow_repo.cancel_workflow(auth.org_id, workflow_id)
    if result.outcome == "not_found" or result.workflow is None:
        raise ProblemDetailError(
            status_code=404,
            title="Not Found",
            detail=f"Workflow '{workflow_id}' was not found.",
        )
    if result.outcome == "not_cancellable":
        raise ProblemDetailError(
            status_code=409,
            title="Conflict",
            detail=f"Workflow '{workflow_id}' is in terminal status '{result.workflow.status}'.",
        )
    if result.outcome == "cancelled":
        await audit_repo.record(
            org_id=auth.org_id,
            actor_key_id=auth.key_id,
            actor_role=auth.role.value,
            action="workflow.cancelled",
            resource_type="workflow",
            resource_id=str(result.workflow.id),
            metadata={"name": result.workflow.name},
        )
    steps = await workflow_repo.get_workflow_steps(auth.org_id, workflow_id)
    return WorkflowResponse.from_record(result.workflow, steps=steps)
