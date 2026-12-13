from datetime import datetime
from typing import Any
from uuid import UUID

from pydantic import AliasChoices, BaseModel, Field

from kiln.store.repo_jobs import JobRecord
from kiln.store.repo_orgs import OrgRecord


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
