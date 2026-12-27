from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Query, Request, Response, status

from kiln.api.deps import get_audit_repo, get_auth_cache, get_org_repo, require_roles
from kiln.api.errors import ProblemDetailError
from kiln.api.schemas import (
    ApiKeyCreatedResponse,
    ApiKeyCreateRequest,
    ApiKeySummaryResponse,
)
from kiln.auth.cache import VerifiedKeyCache
from kiln.auth.keys import AuthContext, Role
from kiln.store.repo_audit import AuditRepository
from kiln.store.repo_orgs import OrgRepository

router = APIRouter(prefix="/v1/api-keys", tags=["api-keys"])

_ALLOWED_KEY_ROLES: dict[str, Role] = {
    Role.VIEWER.value: Role.VIEWER,
    Role.DEVELOPER.value: Role.DEVELOPER,
    Role.ADMIN.value: Role.ADMIN,
}


@router.get("", response_model=list[ApiKeySummaryResponse])
async def list_api_keys(
    auth: Annotated[AuthContext, Depends(require_roles(Role.ADMIN))],
    org_repo: Annotated[OrgRepository, Depends(get_org_repo)],
    include_revoked: bool = False,
    limit: Annotated[int, Query(ge=1, le=500)] = 100,
) -> list[ApiKeySummaryResponse]:
    """List API key metadata for the caller's organization (never returns secrets/hashes)."""
    keys = await org_repo.list_api_keys(
        auth.org_id,
        include_revoked=include_revoked,
        limit=limit,
    )
    return [ApiKeySummaryResponse.from_record(item) for item in keys]


@router.post(
    "",
    status_code=status.HTTP_201_CREATED,
    response_model=ApiKeyCreatedResponse,
)
async def create_api_key(
    body: ApiKeyCreateRequest,
    auth: Annotated[AuthContext, Depends(require_roles(Role.ADMIN))],
    org_repo: Annotated[OrgRepository, Depends(get_org_repo)],
    audit_repo: Annotated[AuditRepository, Depends(get_audit_repo)],
) -> ApiKeyCreatedResponse:
    """Create a new API key scoped to the caller's organization, returning plaintext once."""
    resolved_role = _ALLOWED_KEY_ROLES.get(body.role.strip().lower())
    if resolved_role is None:
        raise ProblemDetailError(
            status_code=400,
            title="Invalid role",
            detail="Role must be one of: viewer, developer, admin.",
            error_type="https://kiln.dev/problems/invalid-role",
        )

    summary, raw_token = await org_repo.create_api_key(auth.org_id, resolved_role)
    await audit_repo.record(
        org_id=auth.org_id,
        actor_key_id=auth.key_id,
        actor_role=auth.role.value,
        action="api_key.created",
        resource_type="api_key",
        resource_id=str(summary.id),
        metadata={"role": summary.role.value, "prefix": summary.prefix},
    )
    return ApiKeyCreatedResponse(
        id=summary.id,
        org_id=summary.org_id,
        prefix=summary.prefix,
        role=summary.role,
        last_used_at=summary.last_used_at,
        revoked_at=summary.revoked_at,
        created_at=summary.created_at,
        api_key=raw_token,
    )


@router.delete("/{key_id}", status_code=status.HTTP_204_NO_CONTENT)
async def revoke_api_key(
    key_id: UUID,
    request: Request,
    auth: Annotated[AuthContext, Depends(require_roles(Role.ADMIN))],
    org_repo: Annotated[OrgRepository, Depends(get_org_repo)],
    audit_repo: Annotated[AuditRepository, Depends(get_audit_repo)],
) -> Response:
    """Revoke an organization API key and evict it from the auth cache immediately."""
    auth_cache: VerifiedKeyCache | None = get_auth_cache(request)
    revoked = await org_repo.revoke_api_key(auth.org_id, key_id)
    if revoked is None:
        existing = await org_repo.get_api_key(auth.org_id, key_id)
        if existing is None:
            raise ProblemDetailError(
                status_code=404,
                title="Not Found",
                detail=f"API key '{key_id}' was not found.",
            )
        if auth_cache is not None:
            auth_cache.invalidate_key_id(key_id)
        return Response(status_code=status.HTTP_204_NO_CONTENT)

    if auth_cache is not None:
        auth_cache.invalidate_key_id(key_id)

    await audit_repo.record(
        org_id=auth.org_id,
        actor_key_id=auth.key_id,
        actor_role=auth.role.value,
        action="api_key.revoked",
        resource_type="api_key",
        resource_id=str(key_id),
        metadata={"prefix": revoked.prefix, "role": revoked.role.value},
    )
    return Response(status_code=status.HTTP_204_NO_CONTENT)
