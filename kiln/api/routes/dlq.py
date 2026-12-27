from datetime import datetime
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Query

from kiln.api.deps import get_audit_repo, get_job_repo, require_roles
from kiln.api.errors import ProblemDetailError
from kiln.api.pagination import decode_cursor, encode_cursor
from kiln.api.schemas import (
    DeadLetterDetailResponse,
    DeadLetterListResponse,
    DeadLetterResponse,
    JobResponse,
)
from kiln.auth.keys import AuthContext, Role
from kiln.observability.metrics import DLQ_ACTIONS_TOTAL
from kiln.store.repo_audit import AuditRepository
from kiln.store.repo_jobs import JobRepository

router = APIRouter(prefix="/v1/dlq", tags=["dlq"])


@router.get("", response_model=DeadLetterListResponse)
async def list_dead_letters(
    auth: Annotated[AuthContext, Depends(require_roles(Role.ADMIN, Role.DEVELOPER, Role.VIEWER))],
    job_repo: Annotated[JobRepository, Depends(get_job_repo)],
    queue: str | None = None,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    cursor: str | None = None,
) -> DeadLetterListResponse:
    """List active dead-letter entries for the caller's organization."""
    cursor_dead_at: datetime | None = None
    cursor_job_id: UUID | None = None
    if cursor is not None:
        cursor_dead_at, cursor_job_id = decode_cursor(cursor)

    rows = await job_repo.list_dead_letters(
        org_id=auth.org_id,
        queue=queue,
        cursor_dead_at=cursor_dead_at,
        cursor_job_id=cursor_job_id,
        limit=limit + 1,
    )
    has_more = len(rows) > limit
    page_rows = rows[:limit]
    next_cursor = (
        encode_cursor(page_rows[-1].dead_at, page_rows[-1].job_id)
        if has_more and page_rows
        else None
    )
    return DeadLetterListResponse(
        items=[DeadLetterResponse.from_record(row) for row in page_rows],
        next_cursor=next_cursor,
    )


@router.get("/{job_id}", response_model=DeadLetterDetailResponse)
async def get_dead_letter(
    job_id: UUID,
    auth: Annotated[AuthContext, Depends(require_roles(Role.ADMIN, Role.DEVELOPER, Role.VIEWER))],
    job_repo: Annotated[JobRepository, Depends(get_job_repo)],
) -> DeadLetterDetailResponse:
    """Inspect a dead-letter entry alongside its job details and attempt history."""
    dlq = await job_repo.get_dead_letter(auth.org_id, job_id)
    if dlq is None:
        raise ProblemDetailError(
            status_code=404,
            title="Not Found",
            detail=f"Dead-letter entry for job '{job_id}' was not found.",
        )

    job = await job_repo.get_job(auth.org_id, job_id)
    if job is None:
        raise ProblemDetailError(
            status_code=404,
            title="Not Found",
            detail=f"Job '{job_id}' was not found.",
        )

    attempts = await job_repo.get_job_attempts(auth.org_id, job_id)
    return DeadLetterDetailResponse(
        job_id=dlq.job_id,
        queue=dlq.queue,
        reason=dlq.reason,
        dead_at=dlq.dead_at,
        retried_at=dlq.retried_at,
        discarded_at=dlq.discarded_at,
        attempts=dlq.attempts,
        max_attempts=dlq.max_attempts,
        last_error=dlq.last_error,
        job=JobResponse.from_record(job, attempts=attempts),
    )


@router.post("/{job_id}:discard", response_model=DeadLetterResponse)
async def discard_dead_letter(
    job_id: UUID,
    auth: Annotated[AuthContext, Depends(require_roles(Role.ADMIN, Role.DEVELOPER))],
    job_repo: Annotated[JobRepository, Depends(get_job_repo)],
    audit_repo: Annotated[AuditRepository, Depends(get_audit_repo)],
) -> DeadLetterResponse:
    """Soft-discard an active dead-letter entry."""
    discarded = await job_repo.discard_dead_letter(auth.org_id, job_id)
    if discarded is None:
        existing = await job_repo.get_dead_letter(auth.org_id, job_id)
        if existing is None:
            raise ProblemDetailError(
                status_code=404,
                title="Not Found",
                detail=f"Dead-letter entry for job '{job_id}' was not found.",
            )
        raise ProblemDetailError(
            status_code=409,
            title="Conflict",
            detail=f"Dead-letter entry for job '{job_id}' was already retried or discarded.",
        )

    DLQ_ACTIONS_TOTAL.labels(action="discarded").inc()
    await audit_repo.record(
        org_id=auth.org_id,
        actor_key_id=auth.key_id,
        actor_role=auth.role.value,
        action="dlq.discarded",
        resource_type="job",
        resource_id=str(discarded.job_id),
        metadata={"queue": discarded.queue},
    )
    return DeadLetterResponse.from_record(discarded)
