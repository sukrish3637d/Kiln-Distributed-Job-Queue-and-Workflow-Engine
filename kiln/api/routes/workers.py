from typing import Annotated

from fastapi import APIRouter, Depends, Query

from kiln.api.deps import get_worker_repo, require_roles
from kiln.api.schemas import WorkerResponse
from kiln.auth.keys import AuthContext, Role
from kiln.store.repo_workers import WorkerRepository

router = APIRouter(prefix="/v1/workers", tags=["workers"])


@router.get("", response_model=list[WorkerResponse])
async def list_workers(
    auth: Annotated[AuthContext, Depends(require_roles(Role.ADMIN, Role.DEVELOPER, Role.VIEWER))],
    worker_repo: Annotated[WorkerRepository, Depends(get_worker_repo)],
    limit: Annotated[int, Query(ge=1, le=500)] = 100,
) -> list[WorkerResponse]:
    """List registered workers for the caller's organization ordered by recent heartbeat."""
    records = await worker_repo.list_workers(auth.org_id, limit=limit)
    return [WorkerResponse.from_record(record) for record in records]
