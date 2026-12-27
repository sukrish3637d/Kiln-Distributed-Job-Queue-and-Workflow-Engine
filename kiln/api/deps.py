import hmac
import math
import time
from collections.abc import Callable
from typing import Annotated
from uuid import UUID

import asyncpg
import structlog
from fastapi import Depends, Header, Request
from opentelemetry import trace

from kiln.api.errors import ProblemDetailError
from kiln.auth.cache import VerifiedKeyCache
from kiln.auth.hashing import verify_secret
from kiln.auth.keys import AuthContext, Role, parse_api_key
from kiln.config import Settings
from kiln.observability.logging import bind_request_context
from kiln.observability.metrics import AUTH_CACHE_TOTAL, QUOTA_EXCEEDED_TOTAL
from kiln.queue.ratelimit import RateLimiter
from kiln.queue.wakeup import WakeupBus
from kiln.store.repo_audit import AuditRepository
from kiln.store.repo_crons import CronRepository
from kiln.store.repo_jobs import JobRepository
from kiln.store.repo_orgs import OrgRepository
from kiln.store.repo_queues import QueueRepository
from kiln.store.repo_usage import OrgPolicies, UsageRepository
from kiln.store.repo_workers import WorkerRepository
from kiln.store.repo_workflows import WorkflowRepository

_logger = structlog.get_logger(__name__)
_ORG_POLICY_CACHE_TTL_S = 15.0
_QUOTA_PROBLEM_TYPE = "https://kiln.dev/problems/quota-exceeded"
_RATE_LIMIT_PROBLEM_TYPE = "https://kiln.dev/problems/rate-limit-exceeded"


def get_settings(request: Request) -> Settings:
    """Retrieve application settings from FastAPI state."""
    settings = request.app.state.settings
    if not isinstance(settings, Settings):
        raise RuntimeError("Application settings are not initialized.")
    return settings


def get_pool(request: Request) -> asyncpg.Pool:
    """Retrieve the asyncpg pool from FastAPI state."""
    pool = request.app.state.pool
    if pool is None:
        raise RuntimeError("Database pool is not initialized.")
    return pool


def get_org_repo(pool: Annotated[asyncpg.Pool, Depends(get_pool)]) -> OrgRepository:
    """Provide an `OrgRepository` bound to the active pool."""
    return OrgRepository(pool)


def get_job_repo(pool: Annotated[asyncpg.Pool, Depends(get_pool)]) -> JobRepository:
    """Provide a `JobRepository` bound to the active pool."""
    return JobRepository(pool)


def get_queue_repo(pool: Annotated[asyncpg.Pool, Depends(get_pool)]) -> QueueRepository:
    """Provide a `QueueRepository` bound to the active pool."""
    return QueueRepository(pool)


def get_worker_repo(pool: Annotated[asyncpg.Pool, Depends(get_pool)]) -> WorkerRepository:
    """Provide a `WorkerRepository` bound to the active pool."""
    return WorkerRepository(pool)


def get_workflow_repo(pool: Annotated[asyncpg.Pool, Depends(get_pool)]) -> WorkflowRepository:
    """Provide a `WorkflowRepository` bound to the active pool."""
    return WorkflowRepository(pool)


def get_cron_repo(pool: Annotated[asyncpg.Pool, Depends(get_pool)]) -> CronRepository:
    """Provide a `CronRepository` bound to the active pool."""
    return CronRepository(pool)


def get_audit_repo(pool: Annotated[asyncpg.Pool, Depends(get_pool)]) -> AuditRepository:
    """Provide an `AuditRepository` bound to the active pool."""
    return AuditRepository(pool)


def get_usage_repo(pool: Annotated[asyncpg.Pool, Depends(get_pool)]) -> UsageRepository:
    """Provide a `UsageRepository` bound to the active pool."""
    return UsageRepository(pool)


def get_wakeup(request: Request) -> WakeupBus | None:
    """Retrieve the optional `WakeupBus` from FastAPI state."""
    wakeup = getattr(request.app.state, "wakeup", None)
    if wakeup is not None and not isinstance(wakeup, WakeupBus):
        raise RuntimeError("Invalid wakeup bus instance on app state.")
    return wakeup


def get_auth_cache(request: Request) -> VerifiedKeyCache | None:
    """Retrieve the optional `VerifiedKeyCache` from FastAPI state."""
    cache = getattr(request.app.state, "auth_cache", None)
    if cache is not None and not isinstance(cache, VerifiedKeyCache):
        raise RuntimeError("Invalid auth cache instance on app state.")
    return cache


def get_rate_limiter(request: Request) -> RateLimiter | None:
    """Retrieve the optional `RateLimiter` from FastAPI state."""
    limiter = getattr(request.app.state, "rate_limiter", None)
    if limiter is not None and not isinstance(limiter, RateLimiter):
        raise RuntimeError("Invalid rate limiter instance on app state.")
    return limiter


async def get_cached_org_policies(
    request: Request,
    org_id: UUID,
    usage_repo: UsageRepository,
) -> OrgPolicies | None:
    """Return `OrgPolicies` with a 15s per-app in-memory monotonic TTL cache."""
    raw_cache = getattr(request.app.state, "org_policy_cache", None)
    cache: dict[UUID, tuple[OrgPolicies, float]] | None = (
        raw_cache if isinstance(raw_cache, dict) else None
    )
    now = time.monotonic()
    if cache is not None:
        cached = cache.get(org_id)
        if cached is not None and now < cached[1]:
            return cached[0]

    policies = await usage_repo.get_org_policies(org_id)
    if policies is not None and cache is not None:
        cache[org_id] = (policies, now + _ORG_POLICY_CACHE_TTL_S)
    return policies


def invalidate_org_policy_cache(request: Request, org_id: UUID) -> None:
    """Evict `org_id` from the in-memory `OrgPolicies` cache."""
    raw_cache = getattr(request.app.state, "org_policy_cache", None)
    if isinstance(raw_cache, dict):
        raw_cache.pop(org_id, None)


async def enforce_job_quotas(
    request: Request,
    org_id: UUID,
    usage_repo: UsageRepository,
    *,
    count: int = 1,
) -> None:
    """Enforce `quota_max_daily_jobs` and `quota_max_active_jobs`, raising `429` if exceeded."""
    policies = await get_cached_org_policies(request, org_id, usage_repo)
    if policies is None:
        return

    today = await usage_repo.get_usage_today(org_id)
    daily_used = today.jobs_enqueued if today is not None else 0
    if daily_used + count > policies.quota_max_daily_jobs:
        QUOTA_EXCEEDED_TOTAL.labels(quota="daily_jobs").inc()
        raise ProblemDetailError(
            status_code=429,
            title="Quota exceeded",
            detail=(
                f"Daily job quota exceeded: {daily_used} + {count} > "
                f"{policies.quota_max_daily_jobs}."
            ),
            error_type=_QUOTA_PROBLEM_TYPE,
        )

    active_jobs = await usage_repo.count_active_jobs(org_id)
    if active_jobs + count > policies.quota_max_active_jobs:
        QUOTA_EXCEEDED_TOTAL.labels(quota="active_jobs").inc()
        raise ProblemDetailError(
            status_code=429,
            title="Quota exceeded",
            detail=(
                f"Active job quota exceeded: {active_jobs} + {count} > "
                f"{policies.quota_max_active_jobs}."
            ),
            error_type=_QUOTA_PROBLEM_TYPE,
        )


def require_bootstrap_token(
    settings: Annotated[Settings, Depends(get_settings)],
    x_bootstrap_token: Annotated[str | None, Header(alias="X-Bootstrap-Token")] = None,
) -> None:
    """Validate the `X-Bootstrap-Token` header in constant time."""
    if x_bootstrap_token is None or not hmac.compare_digest(
        x_bootstrap_token,
        settings.bootstrap_token,
    ):
        raise ProblemDetailError(
            status_code=401,
            title="Unauthorized",
            detail="Invalid or missing bootstrap token.",
        )


async def get_auth_context(
    request: Request,
    settings: Annotated[Settings, Depends(get_settings)],
    org_repo: Annotated[OrgRepository, Depends(get_org_repo)],
    usage_repo: Annotated[UsageRepository, Depends(get_usage_repo)],
    authorization: Annotated[str | None, Header()] = None,
) -> AuthContext:
    """Authenticate a Bearer API key, cache verified context, and enforce org rate limits."""
    if authorization is None:
        raise ProblemDetailError(
            status_code=401,
            title="Unauthorized",
            detail="Missing Authorization header.",
            headers={"WWW-Authenticate": "Bearer"},
        )

    scheme, _, token = authorization.partition(" ")
    if scheme.lower() != "bearer" or not token:
        raise ProblemDetailError(
            status_code=401,
            title="Unauthorized",
            detail="Authorization header must use Bearer token.",
            headers={"WWW-Authenticate": "Bearer"},
        )

    parsed = parse_api_key(token)
    if parsed is None:
        raise ProblemDetailError(
            status_code=401,
            title="Unauthorized",
            detail="Invalid API key format.",
            headers={"WWW-Authenticate": "Bearer"},
        )
    prefix, secret = parsed

    auth_cache = get_auth_cache(request)
    ctx = auth_cache.get(token) if auth_cache is not None else None
    if auth_cache is not None:
        AUTH_CACHE_TOTAL.labels(result="hit" if ctx is not None else "miss").inc()

    if ctx is None:
        key_record = await org_repo.lookup_api_key_by_prefix(prefix)
        if key_record is None or key_record.revoked_at is not None:
            raise ProblemDetailError(
                status_code=401,
                title="Unauthorized",
                detail="Invalid or revoked API key.",
                headers={"WWW-Authenticate": "Bearer"},
            )

        if not await verify_secret(key_record.key_hash, secret):
            raise ProblemDetailError(
                status_code=401,
                title="Unauthorized",
                detail="Invalid API key.",
                headers={"WWW-Authenticate": "Bearer"},
            )

        ctx = AuthContext(
            org_id=key_record.org_id,
            key_id=key_record.id,
            role=key_record.role,
        )
        if auth_cache is not None:
            auth_cache.put(token, ctx)

    bind_request_context(
        org_id=str(ctx.org_id),
        key_id=str(ctx.key_id),
        role=ctx.role.value,
    )
    span = trace.get_current_span()
    if span is not None and span.is_recording():
        span.set_attribute("kiln.org_id", str(ctx.org_id))

    should_touch = (
        auth_cache.should_touch(ctx.key_id, settings.api_key_touch_interval_s)
        if auth_cache is not None
        else True
    )
    if should_touch:
        try:
            await org_repo.touch_api_key_last_used(ctx.org_id, ctx.key_id)
        except Exception as exc:
            _logger.warning(
                "api_key_touch_failed",
                org_id=str(ctx.org_id),
                key_id=str(ctx.key_id),
                error=str(exc),
            )

    rate_limiter = get_rate_limiter(request)
    if settings.rate_limit_enabled and rate_limiter is not None:
        policies = await get_cached_org_policies(request, ctx.org_id, usage_repo)
        if policies is not None:
            decision = await rate_limiter.allow(
                ctx.org_id,
                rps=policies.rate_limit_rps,
                burst=policies.rate_limit_burst,
            )
            request.state.rate_limit = decision
            if not decision.allowed:
                try:
                    await usage_repo.increment_daily(
                        ctx.org_id,
                        rate_limited_requests=1,
                    )
                except Exception as exc:
                    _logger.warning(
                        "usage_rate_limited_increment_failed",
                        org_id=str(ctx.org_id),
                        error=str(exc),
                    )
                retry_after = str(max(1, math.ceil(decision.retry_after_s)))
                raise ProblemDetailError(
                    status_code=429,
                    title="Rate limit exceeded",
                    detail=f"Organization API rate limit exceeded; retry after {retry_after}s.",
                    error_type=_RATE_LIMIT_PROBLEM_TYPE,
                    headers={
                        "Retry-After": retry_after,
                        "X-RateLimit-Limit": str(decision.limit),
                        "X-RateLimit-Remaining": str(decision.remaining),
                    },
                )
            try:
                await usage_repo.increment_daily(ctx.org_id, api_requests=1)
            except Exception as exc:
                _logger.warning(
                    "usage_api_requests_increment_failed",
                    org_id=str(ctx.org_id),
                    error=str(exc),
                )

    return ctx


def require_roles(*allowed: Role) -> Callable[[AuthContext], AuthContext]:
    """Build a FastAPI dependency requiring one of the specified RBAC roles."""
    allowed_roles = frozenset(allowed)

    def _dependency(auth: Annotated[AuthContext, Depends(get_auth_context)]) -> AuthContext:
        if auth.role not in allowed_roles:
            raise ProblemDetailError(
                status_code=403,
                title="Forbidden",
                detail="Insufficient permissions for this operation.",
            )
        return auth

    return _dependency
