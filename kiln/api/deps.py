import hmac
from collections.abc import Callable
from typing import Annotated

import asyncpg
from fastapi import Depends, Header, Request

from kiln.api.errors import ProblemDetailError
from kiln.auth.hashing import verify_secret
from kiln.auth.keys import AuthContext, Role, parse_api_key
from kiln.config import Settings
from kiln.queue.wakeup import WakeupBus
from kiln.store.repo_crons import CronRepository
from kiln.store.repo_jobs import JobRepository
from kiln.store.repo_orgs import OrgRepository
from kiln.store.repo_queues import QueueRepository
from kiln.store.repo_workers import WorkerRepository
from kiln.store.repo_workflows import WorkflowRepository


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


def get_wakeup(request: Request) -> WakeupBus | None:
    """Retrieve the optional `WakeupBus` from FastAPI state."""
    wakeup = getattr(request.app.state, "wakeup", None)
    if wakeup is not None and not isinstance(wakeup, WakeupBus):
        raise RuntimeError("Invalid wakeup bus instance on app state.")
    return wakeup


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
    org_repo: Annotated[OrgRepository, Depends(get_org_repo)],
    authorization: Annotated[str | None, Header()] = None,
) -> AuthContext:
    """Authenticate a Bearer API key and return the tenant `AuthContext`."""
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

    await org_repo.touch_api_key_last_used(key_record.org_id, key_record.id)
    return AuthContext(org_id=key_record.org_id, key_id=key_record.id, role=key_record.role)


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
