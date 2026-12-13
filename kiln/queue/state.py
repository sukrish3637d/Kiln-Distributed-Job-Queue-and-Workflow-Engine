from enum import StrEnum
from uuid import UUID

import uuid6


class JobStatus(StrEnum):
    """Canonical lifecycle statuses for a Kiln job."""

    SCHEDULED = "scheduled"
    PENDING = "pending"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    DEAD = "dead"
    BLOCKED = "blocked"
    CANCELLED = "cancelled"


TERMINAL_STATUSES: frozenset[JobStatus] = frozenset(
    {
        JobStatus.SUCCEEDED,
        JobStatus.DEAD,
        JobStatus.CANCELLED,
    }
)

TRANSITIONS: dict[JobStatus, frozenset[JobStatus]] = {
    JobStatus.SCHEDULED: frozenset({JobStatus.PENDING, JobStatus.CANCELLED}),
    JobStatus.BLOCKED: frozenset({JobStatus.PENDING, JobStatus.CANCELLED}),
    JobStatus.PENDING: frozenset({JobStatus.RUNNING, JobStatus.CANCELLED}),
    JobStatus.RUNNING: frozenset(
        {
            JobStatus.SUCCEEDED,
            JobStatus.SCHEDULED,
            JobStatus.DEAD,
            JobStatus.CANCELLED,
        }
    ),
    JobStatus.SUCCEEDED: frozenset(),
    JobStatus.DEAD: frozenset({JobStatus.PENDING}),
    JobStatus.CANCELLED: frozenset(),
}


class InvalidStateTransitionError(Exception):
    """Raised when attempting an illegal job status transition."""

    def __init__(self, current: JobStatus, target: JobStatus) -> None:
        self.current = current
        self.target = target
        super().__init__(f"Invalid job transition from '{current.value}' to '{target.value}'.")


def assert_transition(current: JobStatus, target: JobStatus) -> None:
    """Validate that transitioning from `current` to `target` is permitted."""
    if target not in TRANSITIONS[current]:
        raise InvalidStateTransitionError(current, target)


def new_uuid7() -> UUID:
    """Generate a time-ordered UUIDv7 as a standard `uuid.UUID` instance."""
    return UUID(bytes=uuid6.uuid7().bytes)
