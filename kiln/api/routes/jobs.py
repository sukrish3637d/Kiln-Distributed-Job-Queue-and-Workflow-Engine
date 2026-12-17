from typing import Annotated
from uuid import UUID

import asyncpg
import orjson
from fastapi import APIRouter, Depends, status

from kiln.api.deps import get_job_repo, get_settings, get_wakeup, require_roles
from kiln.api.errors import ProblemDetailError
from kiln.api.schemas import ClaimJobsRequest, ClaimJobsResponse, EnqueueJobRequest
from kiln.auth.keys import AuthContext, Role
from kiln.config import Settings
from kiln.queue.state import JobStatus
from kiln.queue.wakeup import WakeupBus
from kiln.store.repo_jobs import JobRecord, JobRepository

router = APIRouter(tags=["jobs"])


@router.post(
    "/v1/jobs",
    status_code=status.HTTP_201_CREATED,
    response_model=JobRecord,
)
async def enqueue_job(
    body: EnqueueJobRequest,
    auth: Annotated[AuthContext, Depends(require_roles(Role.ADMIN, Role.DEVELOPER))],
    settings: Annotated[Settings, Depends(get_settings)],
    job_repo: Annotated[JobRepository, Depends(get_job_repo)],
    wakeup: Annotated[WakeupBus | None, Depends(get_wakeup)],
) -> JobRecord:
    """Enqueue a new job in the caller's organization."""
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

    try:
        job = await job_repo.enqueue_job(
            org_id=auth.org_id,
            queue=body.queue,
            payload=body.payload,
            priority=body.priority,
            idempotency_key=body.idempotency_key,
            run_at=body.run_at,
            max_attempts=body.max_attempts,
            timeout_s=body.timeout_s,
            payload_meta=body.payload_meta,
        )
    except asyncpg.UniqueViolationError as exc:
        raise ProblemDetailError(
            status_code=409,
            title="Conflict",
            detail="A job with the given idempotency_key already exists.",
        ) from exc

    if wakeup is not None and job.status == JobStatus.PENDING:
        await wakeup.publish(auth.org_id, job.queue)
    return job


@router.get(
    "/v1/jobs/{job_id}",
    response_model=JobRecord,
)
async def get_job(
    job_id: UUID,
    auth: Annotated[AuthContext, Depends(require_roles(Role.ADMIN, Role.DEVELOPER, Role.VIEWER))],
    job_repo: Annotated[JobRepository, Depends(get_job_repo)],
) -> JobRecord:
    """Fetch a job by ID within the caller's organization."""
    job = await job_repo.get_job(auth.org_id, job_id)
    if job is None:
        raise ProblemDetailError(
            status_code=404,
            title="Not Found",
            detail=f"Job '{job_id}' was not found.",
        )
    return job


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
