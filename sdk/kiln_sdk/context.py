import asyncio
import time
from collections.abc import Awaitable, Callable
from typing import Any

from kiln_sdk.models import ClaimedJob

type JobHandler = Callable[[JobContext, ClaimedJob], Awaitable[Any]]


class JobContext:
    """Execution context passed to a job handler with local monotonic deadlines."""

    def __init__(
        self,
        *,
        job_id: str,
        attempt_id: str,
        worker_id: str,
        queue: str,
        attempts: int,
        max_attempts: int,
        timeout_s: int,
        lease_s: int,
    ) -> None:
        self.job_id = job_id
        self.attempt_id = attempt_id
        self.worker_id = worker_id
        self.queue = queue
        self.attempts = attempts
        self.max_attempts = max_attempts
        self.cancelled: asyncio.Event = asyncio.Event()
        self.cancel_reason: str | None = None

        now = time.monotonic()
        self._timeout_deadline: float = now + timeout_s
        self._lease_deadline: float = now + lease_s

    @property
    def remaining_s(self) -> float:
        """Return seconds remaining until the earlier of timeout or local lease deadline."""
        now = time.monotonic()
        return max(0.0, min(self._timeout_deadline, self._lease_deadline) - now)

    def mark_lease_extended(self, lease_s: int) -> None:
        """Refresh the local monotonic lease deadline after an accepted heartbeat."""
        self._lease_deadline = time.monotonic() + lease_s

    def request_cancel(self, reason: str) -> None:
        """Signal cooperative cancellation to the running job handler."""
        if self.cancel_reason is None:
            self.cancel_reason = reason
        self.cancelled.set()
