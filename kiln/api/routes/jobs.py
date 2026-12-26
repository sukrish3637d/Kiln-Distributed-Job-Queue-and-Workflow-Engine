from datetime import datetime
from typing import Annotated
from uuid import UUID

import orjson
from fastapi import APIRouter, Depends, Query, Response, status

from kiln.api.deps import get_job_repo, get_settings, get_wakeup, require_roles
from kiln.api.errors import ProblemDetailError
from kiln.api.pagination import decode_cursor, encode_cursor
from kiln.api.schemas import (
    ClaimJobsRequest,
    ClaimJobsResponse,
    EnqueueJobRequest,
    JobListResponse,
    JobResponse,
)
from kiln.auth.keys import AuthContext, Role
from kiln.config import Settings
from kiln.queue.state import JobStatus
from kiln.queue.wakeup import WakeupBus
from kiln.store.repo_jobs import JobRepository

router = APIRouter(tags=["jobs"])


@router.post(
    "/v1/jobs",
    status_code=status.HTTP_201_CREATED,
    response_model=JobResponse,
)
async def enqueue_job(
    body: EnqueueJobRequest,
    response: Response,
    auth: Annotated[AuthContext, Depends(require_roles(Role.ADMIN, Role.DEVELOPER))],
    settings: Annotated[Settings, Depends(get_settings)],
    job_repo: Annotated[JobRepository, Depends(get_job_repo)],
    wakeup: Annotated[WakeupBus | None, Depends(get_wakeup)],
) -> JobResponse:
    """Enqueue a new job (201) or return an idempotent replay (200)."""
    payload_bytes = len(orjson.dumps(body.payload))
    if payload_bytes > settings.max_payload_bytes:
        raise ProblemDetailError(
            status_code=413,
            title="Payload Too Large",
            detail=(
                f"Serialized payload size ({payload_bytes} bytes) exceeds "
                f"limit of {settings.max_payload_bytes} bytes."
            ),
        )

    result = await job_repo.enqueue_job_with_replay(
        org_id=auth.org_id,
        queue=body.queue,
        payload=body.payload,
        priority=body.priority,
        idempotency_key=body.idempotency_key,
        run_at=body.run_at,
        max_attempts=body.max_attempts,
        timeout_s=body.timeout_s,
        payload_meta=body.payload_meta,
        retry_base_s=body.retry_base_s,
        retry_cap_s=body.retry_cap_s,
    )

    if result.replayed:
        response.status_code = status.HTTP_200_OK
        response.headers["Kiln-Idempotent-Replay"] = "true"
    else:
        response.status_code = status.HTTP_201_CREATED
        if wakeup is not None and result.job.status == JobStatus.PENDING:
            await wakeup.publish(auth.org_id, result.job.queue)

    return JobResponse.from_record(result.job)


@router.get(
    "/v1/jobs",
    response_model=JobListResponse,
)
async def list_jobs(
    auth: Annotated[AuthContext, Depends(require_roles(Role.ADMIN, Role.DEVELOPER, Role.VIEWER))],
    job_repo: Annotated[JobRepository, Depends(get_job_repo)],
    queue: str | None = None,
    job_status: Annotated[JobStatus | None, Query(alias="status")] = None,
    created_after: datetime | None = None,
    created_before: datetime | None = None,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    cursor: str | None = None,
) -> JobListResponse:
    """List jobs within the caller's organization with keyset cursor pagination."""
    cursor_created_at: datetime | None = None
    cursor_id: UUID | None = None
    if cursor is not None:
        cursor_created_at, cursor_id = decode_cursor(cursor)

    rows = await job_repo.list_jobs(
        org_id=auth.org_id,
        queue=queue,
        status=job_status,
        created_after=created_after,
        created_before=created_before,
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
    return JobListResponse(
        items=[JobResponse.from_record(row) for row in page_rows],
        next_cursor=next_cursor,
    )


@router.post(
    "/v1/jobs:claim",
    response_model=ClaimJobsResponse,
)
async def claim_jobs(
    body: ClaimJobsRequest,
    auth: Annotated[AuthContext, Depends(require_roles(Role.ADMIN, Role.DEVELOPER))],
    job_repo: Annotated[JobRepository, Depends(get_job_repo)],
) -> ClaimJobsResponse:
    """Atomically claim pending jobs for execution using `SKIP LOCKED`."""
    jobs = await job_repo.claim_jobs(
        org_id=auth.org_id,
        queues=body.queues,
        limit=body.max_jobs,
        worker_id=body.worker_id,
        lease_seconds=body.lease_seconds,
    )
    return ClaimJobsResponse(jobs=jobs)


@router.get(
    "/v1/jobs/{job_id}",
    response_model=JobResponse,
)
async def get_job(
    job_id: UUID,
    auth: Annotated[AuthContext, Depends(require_roles(Role.ADMIN, Role.DEVELOPER, Role.VIEWER))],
    job_repo: Annotated[JobRepository, Depends(get_job_repo)],
) -> JobResponse:
    """Fetch a job and its execution attempt history within the caller's organization."""
    job = await job_repo.get_job(auth.org_id, job_id)
    if job is None:
        raise ProblemDetailError(
            status_code=404,
            title="Not Found",
            detail=f"Job '{job_id}' was not found.",
        )
    attempts = await job_repo.get_job_attempts(auth.org_id, job_id)
    return JobResponse.from_record(job, attempts=attempts)


@router.post(
    "/v1/jobs/{job_id}:cancel",
    response_model=JobResponse,
)
async def cancel_job(
    job_id: UUID,
    auth: Annotated[AuthContext, Depends(require_roles(Role.ADMIN, Role.DEVELOPER))],
    job_repo: Annotated[JobRepository, Depends(get_job_repo)],
) -> JobResponse:
    """Cancel a queued job or flag a running job for cooperative cancellation."""
    result = await job_repo.cancel_job(auth.org_id, job_id)
    if result.outcome == "not_found" or result.job is None:
        raise ProblemDetailError(
            status_code=404,
            title="Not Found",
            detail=f"Job '{job_id}' was not found.",
        )
    if result.outcome == "not_cancellable":
        raise ProblemDetailError(
            status_code=409,
            title="Conflict",
            detail=f"Job '{job_id}' is in terminal status '{result.job.status.value}'.",
        )
    return JobResponse.from_record(result.job)


@router.post(
    "/v1/jobs/{job_id}:retry",
    response_model=JobResponse,
)
async def retry_dead_job(
    job_id: UUID,
    auth: Annotated[AuthContext, Depends(require_roles(Role.ADMIN, Role.DEVELOPER))],
    job_repo: Annotated[JobRepository, Depends(get_job_repo)],
    wakeup: Annotated[WakeupBus | None, Depends(get_wakeup)],
) -> JobResponse:
    """Re-enqueue a dead job from the DLQ back to `pending`."""
    retried = await job_repo.retry_dead_job(auth.org_id, job_id)
    if retried is None:
        existing = await job_repo.get_job(auth.org_id, job_id)
        if existing is None:
            raise ProblemDetailError(
                status_code=404,
                title="Not Found",
                detail=f"Job '{job_id}' was not found.",
            )
        raise ProblemDetailError(
            status_code=409,
            title="Conflict",
            detail="Only dead jobs can be retried.",
        )

    if wakeup is not None:
        await wakeup.publish(auth.org_id, retried.queue)
    return JobResponse.from_record(retried)
