import math


class KilnError(Exception):
    """Base exception raised by the Kiln SDK."""


class StaleAttemptError(KilnError):
    """Raised when Complete, Fail, or Heartbeat is rejected due to a stale attempt."""

    def __init__(
        self,
        message: str = "Attempt is no longer active.",
        *,
        job_id: str | None = None,
        attempt_id: str | None = None,
        reason: str = "",
    ) -> None:
        self.job_id = job_id
        self.attempt_id = attempt_id
        self.reason = reason
        super().__init__(message)


class LeaseLostError(KilnError):
    """Raised when a running job loses its lease or a heartbeat is rejected."""

    def __init__(
        self,
        message: str = "Job lease was lost.",
        *,
        job_id: str | None = None,
        attempt_id: str | None = None,
        reason: str = "",
    ) -> None:
        self.job_id = job_id
        self.attempt_id = attempt_id
        self.reason = reason
        super().__init__(message)


class Permanent(KilnError):
    """Non-retryable handler failure that moves the job directly to the dead-letter queue."""


class Retry(KilnError):
    """Signal that the job should be retried, optionally after `after` seconds."""

    def __init__(
        self,
        message: str = "retry requested",
        *,
        after: int | float | None = None,
    ) -> None:
        if after is not None:
            after_val = float(after)
            if not math.isfinite(after_val) or after_val < 0:
                raise ValueError("Retry(after=...) must be a finite number >= 0.")
        self.after = after
        super().__init__(message)


class KilnAPIError(KilnError):
    """RFC 9457 error raised by the Kiln HTTP Client."""

    def __init__(
        self,
        *,
        status_code: int,
        title: str,
        detail: str,
        problem_type: str | None = None,
    ) -> None:
        self.status_code = status_code
        self.title = title
        self.detail = detail
        self.problem_type = problem_type
        super().__init__(f"[{status_code}] {title}: {detail}")
