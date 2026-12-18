from typing import Any

from pydantic import BaseModel, ConfigDict


class ClaimedJob(BaseModel):
    """Immutable payload and metadata for a claimed job attempt."""

    model_config = ConfigDict(frozen=True)

    job_id: str
    attempt_id: str
    queue: str
    payload: dict[str, Any]
    payload_meta: dict[str, Any]
    attempts: int
    max_attempts: int
    timeout_s: int
    lease_expires_at_unix_ms: int
