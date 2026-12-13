from typing import Annotated

import asyncpg
from fastapi import APIRouter, Depends, status

from kiln.api.deps import get_org_repo, require_bootstrap_token
from kiln.api.errors import ProblemDetailError
from kiln.api.schemas import CreateOrgRequest, CreateOrgResponse
from kiln.store.repo_orgs import OrgRepository

router = APIRouter(tags=["orgs"])


@router.post(
    "/v1/orgs",
    status_code=status.HTTP_201_CREATED,
    response_model=CreateOrgResponse,
    dependencies=[Depends(require_bootstrap_token)],
)
async def create_org(
    body: CreateOrgRequest,
    org_repo: Annotated[OrgRepository, Depends(get_org_repo)],
) -> CreateOrgResponse:
    """Create a new organization and provision an initial admin API key."""
    try:
        org, raw_token = await org_repo.create_org_with_admin_key(
            name=body.name,
            plan=body.plan,
        )
    except asyncpg.UniqueViolationError as exc:
        raise ProblemDetailError(
            status_code=409,
            title="Conflict",
            detail=f"Organization '{body.name}' already exists.",
        ) from exc
    return CreateOrgResponse(org=org, api_key=raw_token)
