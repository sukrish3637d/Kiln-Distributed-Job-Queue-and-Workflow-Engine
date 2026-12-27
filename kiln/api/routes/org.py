from datetime import UTC, date, datetime, timedelta
from typing import Annotated

from fastapi import APIRouter, Depends, Request

from kiln.api.deps import (
    get_audit_repo,
    get_cached_org_policies,
    get_usage_repo,
    invalidate_org_policy_cache,
    require_roles,
)
from kiln.api.errors import ProblemDetailError
from kiln.api.schemas import (
    DailyUsageResponse,
    OrgQuotasResponse,
    OrgQuotasUpdateRequest,
    OrgUsageResponse,
)
from kiln.auth.keys import AuthContext, Role
from kiln.store.repo_audit import AuditRepository
from kiln.store.repo_usage import UsageRepository

router = APIRouter(prefix="/v1/org", tags=["org"])

_QUOTA_INVALID_TYPE = "https://kiln.dev/problems/invalid-quota-update"
_NON_NULLABLE_QUOTA_FIELDS = (
    "rate_limit_rps",
    "rate_limit_burst",
    "quota_max_daily_jobs",
    "quota_max_active_jobs",
    "quota_max_queues",
    "quota_max_crons",
)


@router.get("/usage", response_model=OrgUsageResponse)
async def get_org_usage(
    request: Request,
    auth: Annotated[AuthContext, Depends(require_roles(Role.ADMIN, Role.DEVELOPER, Role.VIEWER))],
    usage_repo: Annotated[UsageRepository, Depends(get_usage_repo)],
    start_day: date | None = None,
    end_day: date | None = None,
) -> OrgUsageResponse:
    """Inspect daily usage metrics, live resource counts, and quota policies."""
    today_date = datetime.now(UTC).date()
    resolved_end = end_day if end_day is not None else today_date
    resolved_start = start_day if start_day is not None else (resolved_end - timedelta(days=29))

    if resolved_end < resolved_start:
        raise ProblemDetailError(
            status_code=400,
            title="Invalid date range",
            detail="end_day must be on or after start_day.",
            error_type="https://kiln.dev/problems/invalid-date-range",
        )
    if (resolved_end - resolved_start).days > 366:
        raise ProblemDetailError(
            status_code=400,
            title="Invalid date range",
            detail="Usage query window cannot exceed 366 days.",
            error_type="https://kiln.dev/problems/invalid-date-range",
        )

    policies = await get_cached_org_policies(request, auth.org_id, usage_repo)
    if policies is None:
        raise ProblemDetailError(
            status_code=404,
            title="Not Found",
            detail="Organization was not found.",
        )

    today_row = await usage_repo.get_usage_today(auth.org_id)
    range_rows = await usage_repo.get_usage_range(auth.org_id, resolved_start, resolved_end)
    active_jobs = await usage_repo.count_active_jobs(auth.org_id)
    total_queues = await usage_repo.count_org_queues(auth.org_id)
    total_crons = await usage_repo.count_org_crons(auth.org_id)

    today_resp = (
        DailyUsageResponse.from_record(today_row)
        if today_row is not None
        else DailyUsageResponse.empty_for_day(today_date)
    )
    return OrgUsageResponse(
        today=today_resp,
        days=[DailyUsageResponse.from_record(row) for row in range_rows],
        current_active_jobs=active_jobs,
        current_queues=total_queues,
        current_crons=total_crons,
        quotas=OrgQuotasResponse.from_policies(policies),
    )


@router.get("/quotas", response_model=OrgQuotasResponse)
async def get_org_quotas(
    request: Request,
    auth: Annotated[AuthContext, Depends(require_roles(Role.ADMIN, Role.DEVELOPER, Role.VIEWER))],
    usage_repo: Annotated[UsageRepository, Depends(get_usage_repo)],
) -> OrgQuotasResponse:
    """Return rate-limit and quota settings for the caller's organization."""
    policies = await get_cached_org_policies(request, auth.org_id, usage_repo)
    if policies is None:
        raise ProblemDetailError(
            status_code=404,
            title="Not Found",
            detail="Organization was not found.",
        )
    return OrgQuotasResponse.from_policies(policies)


@router.patch("/quotas", response_model=OrgQuotasResponse)
async def update_org_quotas(
    request: Request,
    body: OrgQuotasUpdateRequest,
    auth: Annotated[AuthContext, Depends(require_roles(Role.ADMIN))],
    usage_repo: Annotated[UsageRepository, Depends(get_usage_repo)],
    audit_repo: Annotated[AuditRepository, Depends(get_audit_repo)],
) -> OrgQuotasResponse:
    """Partially update rate-limit and quota settings for the caller's organization."""
    fields_set = body.model_fields_set
    for fname in _NON_NULLABLE_QUOTA_FIELDS:
        if fname in fields_set and getattr(body, fname) is None:
            raise ProblemDetailError(
                status_code=400,
                title="Invalid quota update",
                detail=f"Field '{fname}' cannot be null.",
                error_type=_QUOTA_INVALID_TYPE,
            )

    existing = await usage_repo.get_org_policies(auth.org_id)
    if existing is None:
        raise ProblemDetailError(
            status_code=404,
            title="Not Found",
            detail="Organization was not found.",
        )

    new_rps = body.rate_limit_rps if body.rate_limit_rps is not None else existing.rate_limit_rps
    new_burst = (
        body.rate_limit_burst if body.rate_limit_burst is not None else existing.rate_limit_burst
    )
    new_daily = (
        body.quota_max_daily_jobs
        if body.quota_max_daily_jobs is not None
        else existing.quota_max_daily_jobs
    )
    new_active = (
        body.quota_max_active_jobs
        if body.quota_max_active_jobs is not None
        else existing.quota_max_active_jobs
    )
    new_queues = (
        body.quota_max_queues if body.quota_max_queues is not None else existing.quota_max_queues
    )
    new_crons = (
        body.quota_max_crons if body.quota_max_crons is not None else existing.quota_max_crons
    )

    updated = await usage_repo.update_org_policies(
        auth.org_id,
        rate_limit_rps=new_rps,
        rate_limit_burst=new_burst,
        quota_max_daily_jobs=new_daily,
        quota_max_active_jobs=new_active,
        quota_max_queues=new_queues,
        quota_max_crons=new_crons,
    )
    if updated is None:
        raise ProblemDetailError(
            status_code=404,
            title="Not Found",
            detail="Organization was not found.",
        )

    invalidate_org_policy_cache(request, auth.org_id)
    await audit_repo.record(
        org_id=auth.org_id,
        actor_key_id=auth.key_id,
        actor_role=auth.role.value,
        action="org.quota_updated",
        resource_type="org",
        resource_id=str(auth.org_id),
        metadata={
            "before": OrgQuotasResponse.from_policies(existing).model_dump(),
            "after": OrgQuotasResponse.from_policies(updated).model_dump(),
        },
    )
    return OrgQuotasResponse.from_policies(updated)
