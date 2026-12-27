from datetime import UTC, datetime
from typing import Annotated
from uuid import UUID

import asyncpg
import orjson
from fastapi import APIRouter, Depends, Query, Request, Response, status

from kiln.api.deps import (
    get_audit_repo,
    get_cached_org_policies,
    get_cron_repo,
    get_settings,
    get_usage_repo,
    require_roles,
)
from kiln.api.errors import ProblemDetailError
from kiln.api.pagination import decode_cursor, encode_cursor
from kiln.api.schemas import (
    CronCreateRequest,
    CronListResponse,
    CronResponse,
    CronUpdateRequest,
)
from kiln.auth.keys import AuthContext, Role
from kiln.config import Settings
from kiln.observability.metrics import QUOTA_EXCEEDED_TOTAL
from kiln.scheduler.cron_expr import next_run_after, parse_timezone, validate_cron_expr
from kiln.store.repo_audit import AuditRepository
from kiln.store.repo_crons import UNSET, CronRepository
from kiln.store.repo_usage import UsageRepository

router = APIRouter(prefix="/v1/crons", tags=["crons"])

_CRON_PROBLEM_TYPE = "https://kiln.dev/problems/invalid-cron"
_NON_NULLABLE_UPDATE_FIELDS = (
    "name",
    "queue",
    "cron_expr",
    "timezone",
    "payload",
    "priority",
    "max_attempts",
    "timeout_s",
    "enabled",
    "misfire_policy",
)


@router.get("", response_model=CronListResponse)
async def list_crons(
    auth: Annotated[AuthContext, Depends(require_roles(Role.ADMIN))],
    cron_repo: Annotated[CronRepository, Depends(get_cron_repo)],
    enabled: bool | None = None,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    cursor: str | None = None,
) -> CronListResponse:
    """List cron schedules for the caller's organization with keyset cursor pagination."""
    cursor_created_at: datetime | None = None
    cursor_id: UUID | None = None
    if cursor is not None:
        cursor_created_at, cursor_id = decode_cursor(cursor)

    rows = await cron_repo.list_crons(
        org_id=auth.org_id,
        enabled=enabled,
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
    return CronListResponse(
        items=[CronResponse.from_record(row) for row in page_rows],
        next_cursor=next_cursor,
    )


@router.get("/{cron_id}", response_model=CronResponse)
async def get_cron(
    cron_id: UUID,
    auth: Annotated[AuthContext, Depends(require_roles(Role.ADMIN))],
    cron_repo: Annotated[CronRepository, Depends(get_cron_repo)],
) -> CronResponse:
    """Fetch a cron schedule within the caller's organization."""
    record = await cron_repo.get_cron(auth.org_id, cron_id)
    if record is None:
        raise ProblemDetailError(
            status_code=404,
            title="Not Found",
            detail=f"Cron '{cron_id}' was not found.",
        )
    return CronResponse.from_record(record)


@router.post(
    "",
    status_code=status.HTTP_201_CREATED,
    response_model=CronResponse,
)
async def create_cron(
    request: Request,
    body: CronCreateRequest,
    auth: Annotated[AuthContext, Depends(require_roles(Role.ADMIN))],
    settings: Annotated[Settings, Depends(get_settings)],
    cron_repo: Annotated[CronRepository, Depends(get_cron_repo)],
    usage_repo: Annotated[UsageRepository, Depends(get_usage_repo)],
    audit_repo: Annotated[AuditRepository, Depends(get_audit_repo)],
) -> CronResponse:
    """Create a new cron schedule."""
    payload_bytes = len(orjson.dumps(body.payload))
    if payload_bytes > settings.max_payload_bytes:
        raise ProblemDetailError(
            status_code=413,
            title="Payload Too Large",
            detail=(
                f"Serialized payload size ({payload_bytes} bytes) exceeds "
                f"limit of {settings.max_payload_bytes} bytes."
            ),
            error_type="https://kiln.dev/problems/payload-too-large",
        )

    try:
        parse_timezone(body.timezone)
        validate_cron_expr(body.cron_expr)
        next_run_at = next_run_after(body.cron_expr, body.timezone, datetime.now(UTC))
    except ValueError as exc:
        raise ProblemDetailError(
            status_code=400,
            title="Invalid cron configuration",
            detail=str(exc),
            error_type=_CRON_PROBLEM_TYPE,
        ) from exc

    policies = await get_cached_org_policies(request, auth.org_id, usage_repo)
    if policies is not None:
        cron_count = await usage_repo.count_org_crons(auth.org_id)
        if cron_count >= policies.quota_max_crons:
            QUOTA_EXCEEDED_TOTAL.labels(quota="crons").inc()
            raise ProblemDetailError(
                status_code=429,
                title="Quota exceeded",
                detail=f"Cron quota exceeded: {cron_count} >= {policies.quota_max_crons}.",
                error_type="https://kiln.dev/problems/quota-exceeded",
            )

    try:
        record = await cron_repo.create_cron(
            org_id=auth.org_id,
            name=body.name,
            queue=body.queue,
            cron_expr=body.cron_expr,
            timezone=body.timezone,
            payload=body.payload,
            priority=body.priority,
            max_attempts=body.max_attempts,
            timeout_s=body.timeout_s,
            retry_base_s=body.retry_base_s,
            retry_cap_s=body.retry_cap_s,
            enabled=body.enabled,
            misfire_policy=body.misfire_policy,
            next_run_at=next_run_at,
        )
    except asyncpg.UniqueViolationError as exc:
        raise ProblemDetailError(
            status_code=409,
            title="Conflict",
            detail=f"Cron '{body.name}' already exists.",
        ) from exc

    await audit_repo.record(
        org_id=auth.org_id,
        actor_key_id=auth.key_id,
        actor_role=auth.role.value,
        action="cron.created",
        resource_type="cron",
        resource_id=str(record.id),
        metadata={"name": record.name, "queue": record.queue, "cron_expr": record.cron_expr},
    )
    return CronResponse.from_record(record)


@router.patch("/{cron_id}", response_model=CronResponse)
async def update_cron(
    cron_id: UUID,
    body: CronUpdateRequest,
    auth: Annotated[AuthContext, Depends(require_roles(Role.ADMIN))],
    settings: Annotated[Settings, Depends(get_settings)],
    cron_repo: Annotated[CronRepository, Depends(get_cron_repo)],
    audit_repo: Annotated[AuditRepository, Depends(get_audit_repo)],
) -> CronResponse:
    """Partially update a cron schedule within the caller's organization."""
    existing = await cron_repo.get_cron(auth.org_id, cron_id)
    if existing is None:
        raise ProblemDetailError(
            status_code=404,
            title="Not Found",
            detail=f"Cron '{cron_id}' was not found.",
        )

    fields_set = body.model_fields_set
    for fname in _NON_NULLABLE_UPDATE_FIELDS:
        if fname in fields_set and getattr(body, fname) is None:
            raise ProblemDetailError(
                status_code=400,
                title="Invalid cron configuration",
                detail=f"Field '{fname}' cannot be null.",
                error_type=_CRON_PROBLEM_TYPE,
            )

    if body.payload is not None:
        payload_bytes = len(orjson.dumps(body.payload))
        if payload_bytes > settings.max_payload_bytes:
            raise ProblemDetailError(
                status_code=413,
                title="Payload Too Large",
                detail=(
                    f"Serialized payload size ({payload_bytes} bytes) exceeds "
                    f"limit of {settings.max_payload_bytes} bytes."
                ),
                error_type="https://kiln.dev/problems/payload-too-large",
            )

    eff_base = body.retry_base_s if "retry_base_s" in fields_set else existing.retry_base_s
    eff_cap = body.retry_cap_s if "retry_cap_s" in fields_set else existing.retry_cap_s
    if eff_base is not None and eff_cap is not None and eff_cap < eff_base:
        raise ProblemDetailError(
            status_code=400,
            title="Invalid cron configuration",
            detail="retry_cap_s must be >= retry_base_s.",
            error_type=_CRON_PROBLEM_TYPE,
        )

    new_expr = body.cron_expr if body.cron_expr is not None else existing.cron_expr
    new_tz = body.timezone if body.timezone is not None else existing.timezone
    try:
        parse_timezone(new_tz)
        validate_cron_expr(new_expr)
        schedule_changed = "cron_expr" in fields_set or "timezone" in fields_set
        reenabled = not existing.enabled and body.enabled is True
        resolved_next = (
            next_run_after(new_expr, new_tz, datetime.now(UTC))
            if (schedule_changed or reenabled)
            else UNSET
        )
    except ValueError as exc:
        raise ProblemDetailError(
            status_code=400,
            title="Invalid cron configuration",
            detail=str(exc),
            error_type=_CRON_PROBLEM_TYPE,
        ) from exc

    try:
        updated = await cron_repo.update_cron(
            org_id=auth.org_id,
            cron_id=cron_id,
            name=body.name if body.name is not None else UNSET,
            queue=body.queue if body.queue is not None else UNSET,
            cron_expr=body.cron_expr if body.cron_expr is not None else UNSET,
            timezone=body.timezone if body.timezone is not None else UNSET,
            payload=body.payload if body.payload is not None else UNSET,
            priority=body.priority if body.priority is not None else UNSET,
            max_attempts=body.max_attempts if body.max_attempts is not None else UNSET,
            timeout_s=body.timeout_s if body.timeout_s is not None else UNSET,
            retry_base_s=body.retry_base_s if "retry_base_s" in fields_set else UNSET,
            retry_cap_s=body.retry_cap_s if "retry_cap_s" in fields_set else UNSET,
            enabled=body.enabled if body.enabled is not None else UNSET,
            misfire_policy=body.misfire_policy if body.misfire_policy is not None else UNSET,
            next_run_at=resolved_next,
        )
    except asyncpg.UniqueViolationError as exc:
        raise ProblemDetailError(
            status_code=409,
            title="Conflict",
            detail=f"Cron '{body.name}' already exists.",
        ) from exc

    if updated is None:
        raise ProblemDetailError(
            status_code=404,
            title="Not Found",
            detail=f"Cron '{cron_id}' was not found.",
        )
    await audit_repo.record(
        org_id=auth.org_id,
        actor_key_id=auth.key_id,
        actor_role=auth.role.value,
        action="cron.updated",
        resource_type="cron",
        resource_id=str(updated.id),
        metadata={"fields": sorted(fields_set)},
    )
    return CronResponse.from_record(updated)


@router.delete("/{cron_id}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_cron(
    cron_id: UUID,
    auth: Annotated[AuthContext, Depends(require_roles(Role.ADMIN))],
    cron_repo: Annotated[CronRepository, Depends(get_cron_repo)],
    audit_repo: Annotated[AuditRepository, Depends(get_audit_repo)],
) -> Response:
    """Delete a cron schedule within the caller's organization."""
    deleted = await cron_repo.delete_cron(auth.org_id, cron_id)
    if not deleted:
        raise ProblemDetailError(
            status_code=404,
            title="Not Found",
            detail=f"Cron '{cron_id}' was not found.",
        )
    await audit_repo.record(
        org_id=auth.org_id,
        actor_key_id=auth.key_id,
        actor_role=auth.role.value,
        action="cron.deleted",
        resource_type="cron",
        resource_id=str(cron_id),
        metadata={},
    )
    return Response(status_code=status.HTTP_204_NO_CONTENT)
