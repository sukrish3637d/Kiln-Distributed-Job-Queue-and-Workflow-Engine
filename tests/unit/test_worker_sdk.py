import time
from typing import Any

import pytest
from kiln_sdk import ClaimedJob, JobContext, Worker


def test_job_context_remaining_s_ignores_wall_clock_skew(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monotonic_now = 1000.0
    wall_now = 1_700_000_000.0

    monkeypatch.setattr(time, "monotonic", lambda: monotonic_now)
    monkeypatch.setattr(time, "time", lambda: wall_now)

    ctx = JobContext(
        job_id="job-1",
        attempt_id="att-1",
        worker_id="wrk-1",
        queue="emails",
        attempts=1,
        max_attempts=3,
        timeout_s=60,
        lease_s=30,
    )
    assert ctx.remaining_s == pytest.approx(30.0)

    # Jump wall clock forward by +1 hour; remaining_s must be unaffected.
    wall_now += 3600.0
    assert ctx.remaining_s == pytest.approx(30.0)

    # Advance monotonic clock 10s, then refresh lease to +30s (timeout still at 50s).
    monotonic_now += 10.0
    assert ctx.remaining_s == pytest.approx(20.0)
    ctx.mark_lease_extended(30)
    assert ctx.remaining_s == pytest.approx(30.0)

    # Refreshing lease far beyond timeout_s still respects the earlier timeout deadline.
    ctx.mark_lease_extended(120)
    assert ctx.remaining_s == pytest.approx(50.0)

    # Past deadline clamps to 0.0.
    monotonic_now += 100.0
    assert ctx.remaining_s == 0.0


def test_job_context_request_cancel_sets_event_and_preserves_first_reason() -> None:
    ctx = JobContext(
        job_id="job-1",
        attempt_id="att-1",
        worker_id="wrk-1",
        queue="emails",
        attempts=1,
        max_attempts=3,
        timeout_s=60,
        lease_s=30,
    )
    assert not ctx.cancelled.is_set()
    assert ctx.cancel_reason is None

    ctx.request_cancel("lease_lost")
    assert ctx.cancelled.is_set()
    assert ctx.cancel_reason == "lease_lost"

    ctx.request_cancel("shutdown")
    assert ctx.cancel_reason == "lease_lost"


@pytest.mark.parametrize(
    "kwargs",
    [
        {"queues": []},
        {"queues": [""]},
        {"concurrency": 0},
        {"concurrency": -2},
        {"lease_s": 0},
        {"lease_s": 4},
        {"heartbeat_interval_s": 0.0},
        {"heartbeat_interval_s": -1.0},
        {"heartbeat_interval_s": 30.0},
        {"heartbeat_interval_s": 35.0},
    ],
)
def test_worker_constructor_validation(kwargs: dict[str, Any]) -> None:
    base: dict[str, Any] = {
        "addr": "127.0.0.1:50051",
        "api_key": "kiln_000000000000_" + "0" * 48,
        "queues": ["emails"],
        "concurrency": 4,
        "lease_s": 30,
        "heartbeat_interval_s": 10.0,
    }
    base.update(kwargs)
    with pytest.raises(ValueError):
        Worker(**base)


def test_worker_rejects_non_coroutine_handler() -> None:
    worker = Worker(
        addr="127.0.0.1:50051",
        api_key="kiln_000000000000_" + "0" * 48,
        queues=["emails"],
    )

    def sync_handler(ctx: JobContext, job: ClaimedJob) -> dict[str, bool]:
        return {"ok": True}

    with pytest.raises(TypeError, match="async def"):
        worker.handle("emails")(sync_handler)


async def test_worker_run_rejects_missing_queue_handler() -> None:
    worker = Worker(
        addr="127.0.0.1:50051",
        api_key="kiln_000000000000_" + "0" * 48,
        queues=["emails", "billing"],
    )

    @worker.handle("emails")
    async def handle_email(ctx: JobContext, job: ClaimedJob) -> None:
        return None

    with pytest.raises(ValueError, match="billing"):
        await worker.run()
