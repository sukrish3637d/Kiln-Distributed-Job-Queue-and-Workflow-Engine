from typing import Annotated

from fastapi import APIRouter, Depends, Query

from kiln.api.deps import get_audit_repo, require_roles
from kiln.api.pagination import decode_cursor, encode_cursor
from kiln.api.schemas import AuditLogListResponse, AuditLogResponse
from kiln.auth.keys import AuthContext, Role
from kiln.store.repo_audit import AuditRepository

router = APIRouter(prefix="/v1/audit-logs", tags=["audit-logs"])


@router.get("", response_model=AuditLogListResponse)
async def list_audit_logs(
    auth: Annotated[AuthContext, Depends(require_roles(Role.ADMIN))],
    audit_repo: Annotated[AuditRepository, Depends(get_audit_repo)],
    action: str | None = None,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    cursor: str | None = None,
) -> AuditLogListResponse:
    """List immutable audit log events for the caller's organization with cursor pagination."""
    parsed_cursor = decode_cursor(cursor) if cursor is not None else None
    rows = await audit_repo.list_logs(
        auth.org_id,
        action=action,
        cursor=parsed_cursor,
        limit=limit + 1,
    )
    has_more = len(rows) > limit
    page_rows = rows[:limit]
    next_cursor = (
        encode_cursor(page_rows[-1].created_at, page_rows[-1].id)
        if has_more and page_rows
        else None
    )
    return AuditLogListResponse(
        items=[AuditLogResponse.from_record(row) for row in page_rows],
        next_cursor=next_cursor,
    )
