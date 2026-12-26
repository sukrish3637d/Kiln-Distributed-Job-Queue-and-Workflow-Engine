import math
from datetime import datetime
from typing import Any
from uuid import UUID

from pydantic import AliasChoices, BaseModel, Field, field_validator, model_validator

from kiln.queue.state import JobStatus
from kiln.store.repo_jobs import DeadLetterRecord, JobAttemptRecord, JobRecord
from kiln.store.repo_orgs import OrgRecord
from kiln.store.repo_queues import QueueRecord, QueueStats
from kiln.store.repo_workers import WorkerRecord


class CreateOrgRequest(BaseModel):
    """Request payload for creating an organization and initial admin key."""

    name: str = Field(min_length=1, max_length=128)
    plan: str = Field(default="free", min_length=1, max_length=64)


class CreateOrgResponse(BaseModel):
    """Response payload returned when creating an organization."""

    org: OrgRecord
    api_key: str


class EnqueueJobRequest(BaseModel):
    """Request payload for enqueuing a job."""

    queue: str = Field(default="default", min_length=1, max_length=128)
    payload: dict[str, Any]
    priority: int = Field(default=5, ge=0, le=9)
    idempotency_key: str | None = Field(default=None, min_length=1, max_length=256)
    run_at: datetime | None = None
    max_attempts: int = Field(default=3, ge=1, le=100)
    timeout_s: int = Field(default=300, ge=1, le=86400)
    payload_meta: dict[str, Any] = Field(default_factory=dict)
    retry_base_s: float | None = Field(default=None, gt=0)
    retry_cap_s: float | None = Field(default=None, gt=0)

    @model_validator(mode="after")
    def _validate_retry_bounds(self) -> "EnqueueJobRequest":
        for name, val in (("retry_base_s", self.retry_base_s), ("retry_cap_s", self.retry_cap_s)):
            if val is not None and not math.isfinite(val):
                raise ValueError(f"{name} must be finite.")
        if (
            self.retry_base_s is not None
            and self.retry_cap_s is not None
            and self.retry_cap_s < self.retry_base_s
        ):
            raise ValueError("retry_cap_s must be >= retry_base_s.")
        return self


class JobAttemptResponse(BaseModel):
    """API representation of a single job execution attempt."""

    id: UUID
    job_id: UUID
    attempt_no: int
    worker_id: UUID
    started_at: datetime
    finished_at: datetime | None = None
    outcome: str | None = None
    error: str | None = None
    duration_ms: int | None = None

    @classmethod
    def from_record(cls, record: JobAttemptRecord) -> "JobAttemptResponse":
        return cls(
            id=record.id,
            job_id=record.job_id,
            attempt_no=record.attempt_no,
            worker_id=record.worker_id,
            started_at=record.started_at,
            finished_at=record.finished_at,
            outcome=record.outcome,
            error=record.error,
            duration_ms=record.duration_ms,
        )


class JobResponse(BaseModel):
    """API representation of a job with optional attempt history."""

    id: UUID
    org_id: UUID
    queue: str
    status: JobStatus
    priority: int
    payload: dict[str, Any]
    payload_meta: dict[str, Any]
    result: Any = None
    idempotency_key: str | None = None
    run_at: datetime
    max_attempts: int
    attempt_count: int
    timeout_s: int
    lease_expires_at: datetime | None = None
    worker_id: UUID | None = None
    current_attempt_id: UUID | None = None
    workflow_id: UUID | None = None
    step_key: str | None = None
    cancel_requested: bool
    last_error: str | None = None
    retry_base_s: float | None = None
    retry_cap_s: float | None = None
    created_at: datetime
    updated_at: datetime
    finished_at: datetime | None = None
    attempts: list[JobAttemptResponse] | None = None

    @classmethod
    def from_record(
        cls,
        record: JobRecord,
        *,
        attempts: list[JobAttemptRecord] | None = None,
    ) -> "JobResponse":
        attempt_items = (
            [JobAttemptResponse.from_record(item) for item in attempts]
            if attempts is not None
            else None
        )
        return cls(
            id=record.id,
            org_id=record.org_id,
            queue=record.queue,
            status=record.status,
            priority=record.priority,
            payload=record.payload,
            payload_meta=record.payload_meta,
            result=record.result,
            idempotency_key=record.idempotency_key,
            run_at=record.run_at,
            max_attempts=record.max_attempts,
            attempt_count=record.attempts,
            timeout_s=record.timeout_s,
            lease_expires_at=record.lease_expires_at,
            worker_id=record.worker_id,
            current_attempt_id=record.current_attempt_id,
            workflow_id=record.workflow_id,
            step_key=record.step_key,
            cancel_requested=record.cancel_requested,
            last_error=record.last_error,
            retry_base_s=record.retry_base_s,
            retry_cap_s=record.retry_cap_s,
            created_at=record.created_at,
            updated_at=record.updated_at,
            finished_at=record.finished_at,
            attempts=attempt_items,
        )


class JobListResponse(BaseModel):
    """Paginated list of jobs."""

    items: list[JobResponse]
    next_cursor: str | None = None


class ClaimJobsRequest(BaseModel):
    """Request payload for claiming pending jobs."""

    queues: list[str] = Field(min_length=1, max_length=64)
    max_jobs: int = Field(
        default=1,
        ge=1,
        le=100,
        validation_alias=AliasChoices("max_jobs", "limit"),
    )
    worker_id: UUID
    lease_seconds: int = Field(default=60, ge=1, le=3600)


class ClaimJobsResponse(BaseModel):
    """Response payload containing claimed jobs."""

    jobs: list[JobRecord]


class QueueCreateRequest(BaseModel):
    """Request payload for creating a queue configuration."""

    name: str = Field(min_length=1, max_length=128, pattern=r"^[a-zA-Z0-9._-]+$")
    max_concurrency: int | None = Field(default=None, ge=1)
    rate_limit_per_sec: float | None = Field(default=None, gt=0)
    default_timeout_s: int = Field(default=300, ge=1, le=86400)
    default_max_attempts: int = Field(default=3, ge=1, le=50)
    paused: bool = False
    retry_base_s: float = Field(default=2.0, gt=0)
    retry_cap_s: float = Field(default=600.0, gt=0)

    @field_validator("name", mode="before")
    @classmethod
    def _strip_name(cls, value: Any) -> Any:
        return value.strip() if isinstance(value, str) else value

    @model_validator(mode="after")
    def _validate_bounds(self) -> "QueueCreateRequest":
        for name, val in (
            ("rate_limit_per_sec", self.rate_limit_per_sec),
            ("retry_base_s", self.retry_base_s),
            ("retry_cap_s", self.retry_cap_s),
        ):
            if val is not None and not math.isfinite(val):
                raise ValueError(f"{name} must be finite.")
        if self.rate_limit_per_sec is not None and self.rate_limit_per_sec < 1:
            raise ValueError("rate_limit_per_sec must be >= 1.")
        if self.retry_cap_s < self.retry_base_s:
            raise ValueError("retry_cap_s must be >= retry_base_s.")
        return self


class QueueUpdateRequest(BaseModel):
    """Request payload for updating queue configuration fields."""

    max_concurrency: int | None = Field(default=None, ge=1)
    rate_limit_per_sec: float | None = Field(default=None, gt=0)
    default_timeout_s: int | None = Field(default=None, ge=1, le=86400)
    default_max_attempts: int | None = Field(default=None, ge=1, le=50)
    paused: bool | None = None
    retry_base_s: float | None = Field(default=None, gt=0)
    retry_cap_s: float | None = Field(default=None, gt=0)

    @model_validator(mode="after")
    def _validate_bounds(self) -> "QueueUpdateRequest":
        for name, val in (
            ("rate_limit_per_sec", self.rate_limit_per_sec),
            ("retry_base_s", self.retry_base_s),
            ("retry_cap_s", self.retry_cap_s),
        ):
            if val is not None and not math.isfinite(val):
                raise ValueError(f"{name} must be finite.")
        if self.rate_limit_per_sec is not None and self.rate_limit_per_sec < 1:
            raise ValueError("rate_limit_per_sec must be >= 1.")
        if (
            self.retry_base_s is not None
            and self.retry_cap_s is not None
            and self.retry_cap_s < self.retry_base_s
        ):
            raise ValueError("retry_cap_s must be >= retry_base_s.")
        return self


class QueueResponse(BaseModel):
    """API representation of a tenant queue policy."""

    id: UUID
    org_id: UUID
    name: str
    max_concurrency: int
    rate_limit_per_sec: int
    default_timeout_s: int
    default_max_attempts: int
    paused: bool
    retry_base_s: float
    retry_cap_s: float
    created_at: datetime

    @classmethod
    def from_record(cls, record: QueueRecord) -> "QueueResponse":
        return cls.model_validate(record.model_dump())


class QueueStatsResponse(BaseModel):
    """Live depth and age statistics for a queue."""

    queue: str
    depths: dict[str, int]
    oldest_pending_age_s: float | None = None
    dlq_depth: int

    @classmethod
    def from_stats(cls, stats: QueueStats) -> "QueueStatsResponse":
        return cls(
            queue=stats.queue,
            depths=stats.depths,
            oldest_pending_age_s=stats.oldest_pending_age_s,
            dlq_depth=stats.dlq_depth,
        )


class DeadLetterResponse(BaseModel):
    """API representation of a dead-letter entry."""

    job_id: UUID
    queue: str
    reason: str
    dead_at: datetime
    retried_at: datetime | None = None
    discarded_at: datetime | None = None
    attempts: int | None = None
    max_attempts: int | None = None
    last_error: str | None = None

    @classmethod
    def from_record(cls, record: DeadLetterRecord) -> "DeadLetterResponse":
        return cls(
            job_id=record.job_id,
            queue=record.queue,
            reason=record.reason,
            dead_at=record.dead_at,
            retried_at=record.retried_at,
            discarded_at=record.discarded_at,
            attempts=record.attempts,
            max_attempts=record.max_attempts,
            last_error=record.last_error,
        )


class DeadLetterDetailResponse(DeadLetterResponse):
    """Dead-letter entry enriched with full job details and attempt history."""

    job: JobResponse


class DeadLetterListResponse(BaseModel):
    """Paginated list of active dead-letter entries."""

    items: list[DeadLetterResponse]
    next_cursor: str | None = None


class WorkerResponse(BaseModel):
    """API representation of a registered worker."""

    id: UUID
    hostname: str | None = None
    pid: int | None = None
    queues: list[str] | None = None
    concurrency: int | None = None
    last_heartbeat_at: datetime
    version: str | None = None
    created_at: datetime | None = None

    @classmethod
    def from_record(cls, record: WorkerRecord) -> "WorkerResponse":
        return cls(
            id=record.id,
            hostname=record.hostname,
            pid=record.pid,
            queues=record.queues,
            concurrency=record.concurrency,
            last_heartbeat_at=record.last_heartbeat_at,
            version=record.version,
            created_at=record.created_at,
        )
