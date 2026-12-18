class KilnError(Exception):
    """Base exception raised by the Kiln Worker SDK."""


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
