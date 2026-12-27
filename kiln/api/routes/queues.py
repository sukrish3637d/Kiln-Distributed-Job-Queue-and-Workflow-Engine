from typing import Annotated

import asyncpg
from fastapi import APIRouter, Depends, Request, status

from kiln.api.deps import (
    get_audit_repo,
    get_cached_org_policies,
    get_queue_repo,
    get_usage_repo,
    get_wakeup,
    require_roles,
)
from kiln.api.errors import ProblemDetailError
from kiln.api.schemas import (
    QueueCreateRequest,
    QueueResponse,
    QueueStatsResponse,
    QueueUpdateRequest,
)
from kiln.auth.keys import AuthContext, Role
from kiln.observability.metrics import QUOTA_EXCEEDED_TOTAL
from kiln.queue.wakeup import WakeupBus
from kiln.store.repo_audit import AuditRepository
from kiln.store.repo_queues import QueueRepository
from kiln.store.repo_usage import UsageRepository

router = APIRouter(prefix="/v1/queues", tags=["queues"])


@router.get("", response_model=list[QueueResponse])
async def list_queues(
    auth: Annotated[AuthContext, Depends(require_roles(Role.ADMIN))],
    queue_repo: Annotated[QueueRepository, Depends(get_queue_repo)],
) -> list[QueueResponse]:
    """List configured queues for the caller's organization."""
    records = await queue_repo.list_queues(auth.org_id)
    return [QueueResponse.from_record(record) for record in records]


@router.post(
    "",
    status_code=status.HTTP_201_CREATED,
    response_model=QueueResponse,
)
async def create_queue(
    request: Request,
    body: QueueCreateRequest,
    auth: Annotated[AuthContext, Depends(require_roles(Role.ADMIN))],
    queue_repo: Annotated[QueueRepository, Depends(get_queue_repo)],
    usage_repo: Annotated[UsageRepository, Depends(get_usage_repo)],
    audit_repo: Annotated[AuditRepository, Depends(get_audit_repo)],
) -> QueueResponse:
    """Create a tenant queue configuration."""
    policies = await get_cached_org_policies(request, auth.org_id, usage_repo)
    if policies is not None:
        queue_count = await usage_repo.count_org_queues(auth.org_id)
        if queue_count >= policies.quota_max_queues:
            QUOTA_EXCEEDED_TOTAL.labels(quota="queues").inc()
            raise ProblemDetailError(
                status_code=429,
                title="Quota exceeded",
                detail=f"Queue quota exceeded: {queue_count} >= {policies.quota_max_queues}.",
                error_type="https://kiln.dev/problems/quota-exceeded",
            )

    max_concurrency = body.max_concurrency if body.max_concurrency is not None else 100
    rate_limit = int(body.rate_limit_per_sec) if body.rate_limit_per_sec is not None else 1000
    try:
        record = await queue_repo.create_queue(
            org_id=auth.org_id,
            name=body.name,
            max_concurrency=max_concurrency,
            rate_limit_per_sec=rate_limit,
            default_timeout_s=body.default_timeout_s,
            default_max_attempts=body.default_max_attempts,
            paused=body.paused,
            retry_base_s=body.retry_base_s,
            retry_cap_s=body.retry_cap_s,
        )
    except asyncpg.UniqueViolationError as exc:
        raise ProblemDetailError(
            status_code=409,
            title="Conflict",
            detail=f"Queue '{body.name}' already exists.",
        ) from exc

    await audit_repo.record(
        org_id=auth.org_id,
        actor_key_id=auth.key_id,
        actor_role=auth.role.value,
        action="queue.created",
        resource_type="queue",
        resource_id=record.name,
        metadata={"name": record.name},
    )
    return QueueResponse.from_record(record)


@router.patch("/{name}", response_model=QueueResponse)
async def update_queue(
    name: str,
    body: QueueUpdateRequest,
    auth: Annotated[AuthContext, Depends(require_roles(Role.ADMIN))],
    queue_repo: Annotated[QueueRepository, Depends(get_queue_repo)],
    audit_repo: Annotated[AuditRepository, Depends(get_audit_repo)],
    wakeup: Annotated[WakeupBus | None, Depends(get_wakeup)],
) -> QueueResponse:
    """Update queue limits, pause flag, or retry backoff configuration."""
    existing = await queue_repo.get_queue(auth.org_id, name)
    if existing is None:
        raise ProblemDetailError(
            status_code=404,
            title="Not Found",
            detail=f"Queue '{name}' was not found.",
        )

    eff_base = body.retry_base_s if body.retry_base_s is not None else existing.retry_base_s
    eff_cap = body.retry_cap_s if body.retry_cap_s is not None else existing.retry_cap_s
    if eff_cap < eff_base:
        raise ProblemDetailError(
            status_code=400,
            title="Bad Request",
            detail="retry_cap_s must be >= retry_base_s.",
        )

    max_concurrency: int | None = None
    if "max_concurrency" in body.model_fields_set:
        max_concurrency = body.max_concurrency if body.max_concurrency is not None else 100

    rate_limit: int | None = None
    if "rate_limit_per_sec" in body.model_fields_set:
        rate_limit = int(body.rate_limit_per_sec) if body.rate_limit_per_sec is not None else 1000

    updated = await queue_repo.update_queue(
        org_id=auth.org_id,
        name=name,
        max_concurrency=max_concurrency,
        rate_limit_per_sec=rate_limit,
        default_timeout_s=body.default_timeout_s,
        default_max_attempts=body.default_max_attempts,
        paused=body.paused,
        retry_base_s=body.retry_base_s,
        retry_cap_s=body.retry_cap_s,
    )
    if updated is None:
        raise ProblemDetailError(
            status_code=404,
            title="Not Found",
            detail=f"Queue '{name}' was not found.",
        )

    await audit_repo.record(
        org_id=auth.org_id,
        actor_key_id=auth.key_id,
        actor_role=auth.role.value,
        action="queue.updated",
        resource_type="queue",
        resource_id=updated.name,
        metadata={"name": updated.name, "fields": sorted(body.model_fields_set)},
    )
    if existing.paused and not updated.paused and wakeup is not None:
        await wakeup.publish(auth.org_id, name)

    return QueueResponse.from_record(updated)


@router.get("/{name}/stats", response_model=QueueStatsResponse)
async def get_queue_stats(
    name: str,
    auth: Annotated[AuthContext, Depends(require_roles(Role.ADMIN, Role.DEVELOPER, Role.VIEWER))],
    queue_repo: Annotated[QueueRepository, Depends(get_queue_repo)],
) -> QueueStatsResponse:
    """Return live job depths, oldest pending age, and DLQ depth for a queue."""
    stats = await queue_repo.get_queue_stats(auth.org_id, name)
    return QueueStatsResponse.from_stats(stats)
