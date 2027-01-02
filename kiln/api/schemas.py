import math
from datetime import date, datetime
from typing import Any, Literal
from uuid import UUID

from pydantic import AliasChoices, BaseModel, Field, field_validator, model_validator

from kiln.auth.keys import Role
from kiln.queue.state import JobStatus
from kiln.store.repo_audit import AuditLogRecord
from kiln.store.repo_crons import CronRecord
from kiln.store.repo_jobs import DeadLetterRecord, JobAttemptRecord, JobRecord
from kiln.store.repo_orgs import ApiKeySummary, OrgRecord
from kiln.store.repo_queues import QueueRecord, QueueStats
from kiln.store.repo_usage import DailyUsageRecord, OrgPolicies
from kiln.store.repo_workers import WorkerRecord
from kiln.store.repo_workflows import WorkflowRecord, WorkflowStepRecord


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


WorkflowStatus = Literal["pending", "running", "succeeded", "failed", "cancelled"]
WorkflowStepStatus = Literal[
    "blocked", "pending", "running", "succeeded", "failed", "skipped", "cancelled"
]
MisfirePolicy = Literal["fire_once", "skip"]


class WorkflowStepResponse(BaseModel):
    """API representation of a DAG workflow step."""

    step_key: str
    job_id: UUID | None = None
    queue: str
    depends_on: list[str]
    continue_on_failure: bool
    condition: dict[str, Any] | None = None
    status: WorkflowStepStatus

    @classmethod
    def from_record(cls, record: WorkflowStepRecord) -> "WorkflowStepResponse":
        return cls(
            step_key=record.step_key,
            job_id=record.job_id,
            queue=record.queue,
            depends_on=record.depends_on,
            continue_on_failure=record.continue_on_failure,
            condition=record.condition,
            status=record.status,
        )


class WorkflowResponse(BaseModel):
    """API representation of a DAG workflow."""

    id: UUID
    name: str
    status: WorkflowStatus
    total_steps: int
    needs_advance: bool
    definition: dict[str, Any]
    created_at: datetime
    updated_at: datetime
    finished_at: datetime | None = None
    steps: list[WorkflowStepResponse] | None = None

    @classmethod
    def from_record(
        cls,
        record: WorkflowRecord,
        *,
        steps: list[WorkflowStepRecord] | None = None,
    ) -> "WorkflowResponse":
        step_items = (
            [WorkflowStepResponse.from_record(item) for item in steps]
            if steps is not None
            else None
        )
        return cls(
            id=record.id,
            name=record.name,
            status=record.status,
            total_steps=record.total_steps,
            needs_advance=record.needs_advance,
            definition=record.definition,
            created_at=record.created_at,
            updated_at=record.updated_at,
            finished_at=record.finished_at,
            steps=step_items,
        )


class WorkflowListResponse(BaseModel):
    """Paginated list of workflows."""

    items: list[WorkflowResponse]
    next_cursor: str | None = None


class CronCreateRequest(BaseModel):
    """Request payload for creating a scheduled cron job."""

    name: str = Field(min_length=1, max_length=128, pattern=r"^[a-zA-Z0-9._-]+$")
    queue: str = Field(min_length=1, max_length=128, pattern=r"^[a-zA-Z0-9._-]+$")
    cron_expr: str = Field(min_length=1, max_length=128)
    timezone: str = Field(default="UTC", min_length=1, max_length=128)
    payload: dict[str, Any] = Field(default_factory=dict)
    priority: int = Field(default=5, ge=0, le=9)
    max_attempts: int = Field(default=3, ge=1, le=50)
    timeout_s: int = Field(default=300, ge=1, le=86400)
    retry_base_s: float | None = Field(default=None, gt=0)
    retry_cap_s: float | None = Field(default=None, gt=0)
    enabled: bool = True
    misfire_policy: MisfirePolicy = "fire_once"

    @field_validator("name", "queue", mode="before")
    @classmethod
    def _strip_identifiers(cls, value: Any) -> Any:
        return value.strip() if isinstance(value, str) else value

    @model_validator(mode="after")
    def _validate_retry_bounds(self) -> "CronCreateRequest":
        for fname, val in (
            ("retry_base_s", self.retry_base_s),
            ("retry_cap_s", self.retry_cap_s),
        ):
            if val is not None and not math.isfinite(val):
                raise ValueError(f"{fname} must be finite.")
        if (
            self.retry_base_s is not None
            and self.retry_cap_s is not None
            and self.retry_cap_s < self.retry_base_s
        ):
            raise ValueError("retry_cap_s must be >= retry_base_s.")
        return self


class CronUpdateRequest(BaseModel):
    """Request payload for updating a scheduled cron job."""

    name: str | None = Field(
        default=None, min_length=1, max_length=128, pattern=r"^[a-zA-Z0-9._-]+$"
    )
    queue: str | None = Field(
        default=None, min_length=1, max_length=128, pattern=r"^[a-zA-Z0-9._-]+$"
    )
    cron_expr: str | None = Field(default=None, min_length=1, max_length=128)
    timezone: str | None = Field(default=None, min_length=1, max_length=128)
    payload: dict[str, Any] | None = None
    priority: int | None = Field(default=None, ge=0, le=9)
    max_attempts: int | None = Field(default=None, ge=1, le=50)
    timeout_s: int | None = Field(default=None, ge=1, le=86400)
    retry_base_s: float | None = Field(default=None, gt=0)
    retry_cap_s: float | None = Field(default=None, gt=0)
    enabled: bool | None = None
    misfire_policy: MisfirePolicy | None = None

    @field_validator("name", "queue", mode="before")
    @classmethod
    def _strip_identifiers(cls, value: Any) -> Any:
        return value.strip() if isinstance(value, str) else value

    @model_validator(mode="after")
    def _validate_retry_bounds(self) -> "CronUpdateRequest":
        for fname, val in (
            ("retry_base_s", self.retry_base_s),
            ("retry_cap_s", self.retry_cap_s),
        ):
            if val is not None and not math.isfinite(val):
                raise ValueError(f"{fname} must be finite.")
        if (
            self.retry_base_s is not None
            and self.retry_cap_s is not None
            and self.retry_cap_s < self.retry_base_s
        ):
            raise ValueError("retry_cap_s must be >= retry_base_s.")
        return self


class CronResponse(BaseModel):
    """API representation of a scheduled cron job."""

    id: UUID
    name: str
    queue: str
    cron_expr: str
    timezone: str
    payload: dict[str, Any]
    priority: int
    max_attempts: int
    timeout_s: int
    retry_base_s: float | None = None
    retry_cap_s: float | None = None
    enabled: bool
    misfire_policy: MisfirePolicy
    next_run_at: datetime
    last_run_at: datetime | None = None
    created_at: datetime
    updated_at: datetime

    @classmethod
    def from_record(cls, record: CronRecord) -> "CronResponse":
        return cls(
            id=record.id,
            name=record.name,
            queue=record.queue,
            cron_expr=record.cron_expr,
            timezone=record.timezone,
            payload=record.payload,
            priority=record.priority,
            max_attempts=record.max_attempts,
            timeout_s=record.timeout_s,
            retry_base_s=record.retry_base_s,
            retry_cap_s=record.retry_cap_s,
            enabled=record.enabled,
            misfire_policy=record.misfire_policy,
            next_run_at=record.next_run_at,
            last_run_at=record.last_run_at,
            created_at=record.created_at,
            updated_at=record.updated_at,
        )


class CronListResponse(BaseModel):
    """Paginated list of cron schedules."""

    items: list[CronResponse]
    next_cursor: str | None = None


class ApiKeyCreateRequest(BaseModel):
    """Request payload for creating an organization API key."""

    role: str = Field(min_length=1, max_length=32)


class ApiKeySummaryResponse(BaseModel):
    """API representation of an API key without any secret or hash material."""

    id: UUID
    org_id: UUID
    prefix: str
    role: Role
    last_used_at: datetime | None = None
    revoked_at: datetime | None = None
    created_at: datetime

    @classmethod
    def from_record(cls, record: ApiKeySummary) -> "ApiKeySummaryResponse":
        return cls(
            id=record.id,
            org_id=record.org_id,
            prefix=record.prefix,
            role=record.role,
            last_used_at=record.last_used_at,
            revoked_at=record.revoked_at,
            created_at=record.created_at,
        )


class ApiKeyCreatedResponse(ApiKeySummaryResponse):
    """One-time response returned when creating an API key."""

    api_key: str


class DailyUsageResponse(BaseModel):
    """Daily usage counters for a single UTC calendar day."""

    day: date
    jobs_enqueued: int
    jobs_succeeded: int
    jobs_failed: int
    jobs_dead: int
    jobs_cancelled: int
    api_requests: int
    rate_limited_requests: int
    updated_at: datetime | None = None

    @classmethod
    def from_record(cls, record: DailyUsageRecord) -> "DailyUsageResponse":
        return cls(
            day=record.day,
            jobs_enqueued=record.jobs_enqueued,
            jobs_succeeded=record.jobs_succeeded,
            jobs_failed=record.jobs_failed,
            jobs_dead=record.jobs_dead,
            jobs_cancelled=record.jobs_cancelled,
            api_requests=record.api_requests,
            rate_limited_requests=record.rate_limited_requests,
            updated_at=record.updated_at,
        )

    @classmethod
    def empty_for_day(cls, day: date) -> "DailyUsageResponse":
        return cls(
            day=day,
            jobs_enqueued=0,
            jobs_succeeded=0,
            jobs_failed=0,
            jobs_dead=0,
            jobs_cancelled=0,
            api_requests=0,
            rate_limited_requests=0,
            updated_at=None,
        )


class OrgQuotasResponse(BaseModel):
    """Rate-limit and quota settings for an organization."""

    rate_limit_rps: float
    rate_limit_burst: int
    quota_max_daily_jobs: int
    quota_max_active_jobs: int
    quota_max_queues: int
    quota_max_crons: int

    @classmethod
    def from_policies(cls, policies: OrgPolicies) -> "OrgQuotasResponse":
        return cls(
            rate_limit_rps=policies.rate_limit_rps,
            rate_limit_burst=policies.rate_limit_burst,
            quota_max_daily_jobs=policies.quota_max_daily_jobs,
            quota_max_active_jobs=policies.quota_max_active_jobs,
            quota_max_queues=policies.quota_max_queues,
            quota_max_crons=policies.quota_max_crons,
        )


class OrgQuotasUpdateRequest(BaseModel):
    """Partial update payload for organization rate-limit and quota policies."""

    rate_limit_rps: float | None = Field(default=None, gt=0)
    rate_limit_burst: int | None = Field(default=None, ge=1)
    quota_max_daily_jobs: int | None = Field(default=None, ge=1)
    quota_max_active_jobs: int | None = Field(default=None, ge=1)
    quota_max_queues: int | None = Field(default=None, ge=1)
    quota_max_crons: int | None = Field(default=None, ge=1)

    @model_validator(mode="after")
    def _validate_finite(self) -> "OrgQuotasUpdateRequest":
        if self.rate_limit_rps is not None and not math.isfinite(self.rate_limit_rps):
            raise ValueError("rate_limit_rps must be finite.")
        return self


class OrgUsageResponse(BaseModel):
    """Organization usage summary across today, history, live resources, and quotas."""

    today: DailyUsageResponse
    days: list[DailyUsageResponse]
    current_active_jobs: int
    current_queues: int
    current_crons: int
    quotas: OrgQuotasResponse


class AuditLogResponse(BaseModel):
    """API representation of an immutable organization audit event."""

    id: UUID
    org_id: UUID
    actor_key_id: UUID | None = None
    actor_role: str
    action: str
    resource_type: str
    resource_id: str | None = None
    metadata: dict[str, Any]
    created_at: datetime

    @classmethod
    def from_record(cls, record: AuditLogRecord) -> "AuditLogResponse":
        return cls(
            id=record.id,
            org_id=record.org_id,
            actor_key_id=record.actor_key_id,
            actor_role=record.actor_role,
            action=record.action,
            resource_type=record.resource_type,
            resource_id=record.resource_id,
            metadata=record.metadata,
            created_at=record.created_at,
        )


class AuditLogListResponse(BaseModel):
    """Paginated list of audit log entries."""

    items: list[AuditLogResponse]
    next_cursor: str | None = None


class BatchEnqueueRequest(BaseModel):
    """Request payload for bulk-enqueuing up to 500 jobs atomically."""

    jobs: list[EnqueueJobRequest] = Field(min_length=1, max_length=500)


class BatchEnqueueItemResponse(BaseModel):
    """Single item result in a batch enqueue response."""

    job: JobResponse
    replayed: bool


class BatchEnqueueResponse(BaseModel):
    """Response payload preserving input order for `POST /v1/jobs:batch`."""

    items: list[BatchEnqueueItemResponse]
    enqueued_count: int
    replayed_count: int
