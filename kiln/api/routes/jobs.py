from collections import Counter
from datetime import datetime
from typing import Annotated
from uuid import UUID

import asyncpg
import orjson
from fastapi import APIRouter, Depends, Query, Request, Response, status

from kiln.api.deps import (
    enforce_job_quotas,
    get_audit_repo,
    get_job_repo,
    get_pool,
    get_settings,
    get_usage_repo,
    get_wakeup,
    require_roles,
)
from kiln.api.errors import ProblemDetailError
from kiln.api.pagination import decode_cursor, encode_cursor
from kiln.api.schemas import (
    BatchEnqueueItemResponse,
    BatchEnqueueRequest,
    BatchEnqueueResponse,
    ClaimJobsRequest,
    ClaimJobsResponse,
    EnqueueJobRequest,
    JobListResponse,
    JobResponse,
)
from kiln.auth.keys import AuthContext, Role
from kiln.config import Settings
from kiln.observability.metrics import (
    DLQ_ACTIONS_TOTAL,
    JOB_WAIT_SECONDS,
    JOBS_CLAIMED_TOTAL,
    JOBS_ENQUEUED_TOTAL,
)
from kiln.observability.tracing import inject_trace_meta
from kiln.queue.state import JobStatus
from kiln.queue.wakeup import WakeupBus
from kiln.store.repo_audit import AuditRepository
from kiln.store.repo_jobs import BatchJobItem, JobRepository
from kiln.store.repo_usage import UsageRepository, increment_usage_daily

router = APIRouter(tags=["jobs"])
_MAX_BATCH_BYTES = 10 * 1024 * 1024


@router.post(
    "/v1/jobs",
    status_code=status.HTTP_201_CREATED,
    response_model=JobResponse,
)
async def enqueue_job(
    request: Request,
    body: EnqueueJobRequest,
    response: Response,
    auth: Annotated[AuthContext, Depends(require_roles(Role.ADMIN, Role.DEVELOPER))],
    settings: Annotated[Settings, Depends(get_settings)],
    job_repo: Annotated[JobRepository, Depends(get_job_repo)],
    usage_repo: Annotated[UsageRepository, Depends(get_usage_repo)],
    audit_repo: Annotated[AuditRepository, Depends(get_audit_repo)],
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

    if body.idempotency_key is not None:
        existing = await job_repo.get_job_by_idempotency_key(auth.org_id, body.idempotency_key)
        if existing is not None:
            JOBS_ENQUEUED_TOTAL.labels(queue=existing.queue, replayed="true").inc()
            response.status_code = status.HTTP_200_OK
            response.headers["Kiln-Idempotent-Replay"] = "true"
            return JobResponse.from_record(existing)

    await enforce_job_quotas(request, auth.org_id, usage_repo, count=1)

    traced_meta = inject_trace_meta(body.payload_meta)
    result = await job_repo.enqueue_job_with_replay(
        org_id=auth.org_id,
        queue=body.queue,
        payload=body.payload,
        priority=body.priority,
        idempotency_key=body.idempotency_key,
        run_at=body.run_at,
        max_attempts=body.max_attempts,
        timeout_s=body.timeout_s,
        payload_meta=traced_meta,
        retry_base_s=body.retry_base_s,
        retry_cap_s=body.retry_cap_s,
    )

    if result.replayed:
        JOBS_ENQUEUED_TOTAL.labels(queue=result.job.queue, replayed="true").inc()
        response.status_code = status.HTTP_200_OK
        response.headers["Kiln-Idempotent-Replay"] = "true"
    else:
        JOBS_ENQUEUED_TOTAL.labels(queue=result.job.queue, replayed="false").inc()
        response.status_code = status.HTTP_201_CREATED
        await usage_repo.increment_daily(auth.org_id, jobs_enqueued=1)
        await audit_repo.record(
            org_id=auth.org_id,
            actor_key_id=auth.key_id,
            actor_role=auth.role.value,
            action="job.enqueued",
            resource_type="job",
            resource_id=str(result.job.id),
            metadata={"queue": result.job.queue, "priority": result.job.priority},
        )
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
    for job in jobs:
        JOBS_CLAIMED_TOTAL.labels(queue=job.queue).inc()
        wait_s = max(0.0, (job.updated_at - job.run_at).total_seconds())
        JOB_WAIT_SECONDS.labels(queue=job.queue).observe(wait_s)
    return ClaimJobsResponse(jobs=jobs)


@router.post(
    "/v1/jobs:batch",
    status_code=status.HTTP_201_CREATED,
    response_model=BatchEnqueueResponse,
)
async def enqueue_jobs_batch(
    request: Request,
    body: BatchEnqueueRequest,
    response: Response,
    auth: Annotated[AuthContext, Depends(require_roles(Role.ADMIN, Role.DEVELOPER))],
    settings: Annotated[Settings, Depends(get_settings)],
    pool: Annotated[asyncpg.Pool, Depends(get_pool)],
    job_repo: Annotated[JobRepository, Depends(get_job_repo)],
    usage_repo: Annotated[UsageRepository, Depends(get_usage_repo)],
    audit_repo: Annotated[AuditRepository, Depends(get_audit_repo)],
    wakeup: Annotated[WakeupBus | None, Depends(get_wakeup)],
) -> BatchEnqueueResponse:
    """Bulk-enqueue up to 500 jobs atomically, deduplicating idempotency keys."""
    total_payload_bytes = 0
    for idx, item in enumerate(body.jobs):
        item_bytes = len(orjson.dumps(item.payload))
        if item_bytes > settings.max_payload_bytes:
            raise ProblemDetailError(
                status_code=413,
                title="Payload Too Large",
                detail=(
                    f"Batch item {idx} payload size ({item_bytes} bytes) exceeds "
                    f"limit of {settings.max_payload_bytes} bytes."
                ),
            )
        total_payload_bytes += item_bytes

    raw_body_bytes = len(await request.body())
    if total_payload_bytes > _MAX_BATCH_BYTES or raw_body_bytes > _MAX_BATCH_BYTES:
        raise ProblemDetailError(
            status_code=413,
            title="Payload Too Large",
            detail=f"Batch serialized size exceeds limit of {_MAX_BATCH_BYTES} bytes.",
        )

    unique_keys = list(
        dict.fromkeys(
            item.idempotency_key for item in body.jobs if item.idempotency_key is not None
        )
    )
    existing_by_key = (
        await job_repo.get_jobs_by_idempotency_keys(auth.org_id, unique_keys)
        if unique_keys
        else {}
    )
    new_count = sum(1 for key in unique_keys if key not in existing_by_key) + sum(
        1 for item in body.jobs if item.idempotency_key is None
    )
    if new_count > 0:
        await enforce_job_quotas(request, auth.org_id, usage_repo, count=new_count)

    batch_items = [
        BatchJobItem(
            queue=item.queue,
            payload=item.payload,
            priority=item.priority,
            idempotency_key=item.idempotency_key,
            run_at=item.run_at,
            max_attempts=item.max_attempts,
            timeout_s=item.timeout_s,
            payload_meta=inject_trace_meta(item.payload_meta),
            retry_base_s=item.retry_base_s,
            retry_cap_s=item.retry_cap_s,
        )
        for item in body.jobs
    ]

    async with pool.acquire() as conn, conn.transaction():
        results = await job_repo.enqueue_jobs_batch(
            org_id=auth.org_id,
            items=batch_items,
            conn=conn,
        )
        enqueued_count = sum(1 for res in results if not res.replayed)
        replayed_count = len(results) - enqueued_count
        if enqueued_count > 0:
            await increment_usage_daily(conn, auth.org_id, jobs_enqueued=enqueued_count)
        await audit_repo.record(
            org_id=auth.org_id,
            actor_key_id=auth.key_id,
            actor_role=auth.role.value,
            action="job.batch_enqueued",
            resource_type="job_batch",
            resource_id=None,
            metadata={
                "requested": len(body.jobs),
                "enqueued": enqueued_count,
                "replayed": replayed_count,
            },
            conn=conn,
        )

    metric_counts = Counter(
        (res.job.queue, "true" if res.replayed else "false") for res in results
    )
    for (queue_name, replayed_flag), count in metric_counts.items():
        JOBS_ENQUEUED_TOTAL.labels(queue=queue_name, replayed=replayed_flag).inc(count)

    response.status_code = status.HTTP_200_OK if enqueued_count == 0 else status.HTTP_201_CREATED

    if wakeup is not None and enqueued_count > 0:
        pending_queues = dict.fromkeys(
            res.job.queue
            for res in results
            if not res.replayed and res.job.status == JobStatus.PENDING
        )
        for queue_name in pending_queues:
            await wakeup.publish(auth.org_id, queue_name)

    return BatchEnqueueResponse(
        items=[
            BatchEnqueueItemResponse(
                job=JobResponse.from_record(res.job),
                replayed=res.replayed,
            )
            for res in results
        ],
        enqueued_count=enqueued_count,
        replayed_count=replayed_count,
    )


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
    audit_repo: Annotated[AuditRepository, Depends(get_audit_repo)],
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
    if result.outcome in ("cancelled", "cancel_requested"):
        await audit_repo.record(
            org_id=auth.org_id,
            actor_key_id=auth.key_id,
            actor_role=auth.role.value,
            action="job.cancelled",
            resource_type="job",
            resource_id=str(result.job.id),
            metadata={"outcome": result.outcome},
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
    audit_repo: Annotated[AuditRepository, Depends(get_audit_repo)],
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

    DLQ_ACTIONS_TOTAL.labels(action="retried").inc()
    await audit_repo.record(
        org_id=auth.org_id,
        actor_key_id=auth.key_id,
        actor_role=auth.role.value,
        action="job.retried",
        resource_type="job",
        resource_id=str(retried.id),
        metadata={"queue": retried.queue},
    )
    if wakeup is not None:
        await wakeup.publish(auth.org_id, retried.queue)
    return JobResponse.from_record(retried)
