import asyncio
from datetime import datetime
from typing import Any
from uuid import UUID, uuid4

import grpc
from kiln_sdk import ClaimedJob, JobContext, Worker

from kiln.queue.state import JobStatus
from kiln.scheduler.promote import promote_due_jobs
from kiln.scheduler.reaper import reap_expired_leases
from kiln.store.repo_jobs import JobRepository
from kiln.store.repo_orgs import OrgRepository
from kiln.v1 import dispatcher_pb2, dispatcher_pb2_grpc
from tests.conftest import GrpcEnv


async def _create_org(grpc_env: GrpcEnv, prefix: str) -> tuple[UUID, str]:
    org_repo = OrgRepository(grpc_env.pool)
    org, api_key = await org_repo.create_org_with_admin_key(
        name=f"{prefix}-{uuid4().hex[:8]}",
        plan="pro",
    )
    return org.id, api_key


def _auth_metadata(api_key: str) -> tuple[tuple[str, str], ...]:
    return (("authorization", f"Bearer {api_key}"),)


async def _fetch_attempts(grpc_env: GrpcEnv, org_id: UUID, job_id: UUID) -> list[dict[str, Any]]:
    async with grpc_env.pool.acquire() as conn:
        rows = await conn.fetch(
            """
            SELECT id, attempt_no, worker_id, started_at, finished_at, outcome, error, duration_ms
            FROM job_attempts
            WHERE org_id = $1 AND job_id = $2
            ORDER BY attempt_no ASC
            """,
            org_id,
            job_id,
        )
    return [dict(row) for row in rows]


async def _register_worker(stub: Any, api_key: str, queue: str) -> str:
    resp = await stub.Register(
        dispatcher_pb2.RegisterRequest(
            hostname="test-host",
            pid=1234,
            queues=[queue],
            concurrency=4,
            sdk_version="0.1.0",
        ),
        metadata=_auth_metadata(api_key),
    )
    return str(resp.worker_id)


async def test_100_workers_claiming_one_job(grpc_env: GrpcEnv) -> None:
    org_id, api_key = await _create_org(grpc_env, "claim-100")
    job_repo = JobRepository(grpc_env.pool)
    job = await job_repo.enqueue_job(
        org_id=org_id,
        queue="single",
        payload={"task": "once"},
    )
    metadata = _auth_metadata(api_key)

    async with grpc.aio.insecure_channel(grpc_env.addr) as channel:
        stub = dispatcher_pb2_grpc.DispatcherStub(channel)  # type: ignore[no-untyped-call]
        responses = await asyncio.gather(
            *(
                stub.Claim(
                    dispatcher_pb2.ClaimRequest(
                        worker_id=str(uuid4()),
                        queues=["single"],
                        max_jobs=1,
                        lease_s=30,
                        wait_ms=0,
                    ),
                    metadata=metadata,
                )
                for _ in range(100)
            )
        )

    non_empty = [resp for resp in responses if len(resp.jobs) > 0]
    empty = [resp for resp in responses if len(resp.jobs) == 0]
    assert len(non_empty) == 1
    assert len(empty) == 99
    assert len(non_empty[0].jobs) == 1

    claimed_pb = non_empty[0].jobs[0]
    assert claimed_pb.job_id == str(job.id)

    db_job = await job_repo.get_job(org_id, job.id)
    assert db_job is not None
    assert db_job.status == JobStatus.RUNNING
    assert db_job.attempts == 1
    assert db_job.current_attempt_id is not None
    assert str(db_job.current_attempt_id) == claimed_pb.attempt_id

    attempts = await _fetch_attempts(grpc_env, org_id, job.id)
    assert len(attempts) == 1
    assert attempts[0]["id"] == db_job.current_attempt_id
    assert attempts[0]["finished_at"] is None


async def test_worker_sdk_heartbeat_extends_lease_and_completes(grpc_env: GrpcEnv) -> None:
    org_id, api_key = await _create_org(grpc_env, "hb-extend")
    job_repo = JobRepository(grpc_env.pool)
    job = await job_repo.enqueue_job(
        org_id=org_id,
        queue="hb-test",
        payload={"work": "slow"},
        timeout_s=30,
    )

    lease_checks: dict[str, Any] = {}
    handler_done = asyncio.Event()
    stop_event = asyncio.Event()

    worker = Worker(
        addr=grpc_env.addr,
        api_key=api_key,
        queues=["hb-test"],
        concurrency=1,
        lease_s=5,
        heartbeat_interval_s=0.4,
        wait_ms=200,
        drain_timeout_s=5.0,
    )

    @worker.handle("hb-test")
    async def handle_hb(ctx: JobContext, claimed: ClaimedJob) -> dict[str, bool]:
        async with grpc_env.pool.acquire() as conn:
            initial_lease: datetime = await conn.fetchval(
                "SELECT lease_expires_at FROM jobs WHERE org_id = $1 AND id = $2",
                org_id,
                UUID(claimed.job_id),
            )
        await asyncio.sleep(1.2)
        async with grpc_env.pool.acquire() as conn:
            updated_lease: datetime = await conn.fetchval(
                "SELECT lease_expires_at FROM jobs WHERE org_id = $1 AND id = $2",
                org_id,
                UUID(claimed.job_id),
            )
        lease_checks["initial"] = initial_lease
        lease_checks["updated"] = updated_lease
        lease_checks["remaining_s"] = ctx.remaining_s
        handler_done.set()
        return {"ok": True}

    worker_task = asyncio.create_task(worker.run(stop_event=stop_event))
    try:
        await asyncio.wait_for(handler_done.wait(), timeout=10.0)
    finally:
        stop_event.set()
        await asyncio.wait_for(worker_task, timeout=10.0)

    assert lease_checks["remaining_s"] > 0
    assert lease_checks["updated"] > lease_checks["initial"]

    db_job = await job_repo.get_job(org_id, job.id)
    assert db_job is not None
    assert db_job.status == JobStatus.SUCCEEDED
    assert db_job.result == {"ok": True}

    attempts = await _fetch_attempts(grpc_env, org_id, job.id)
    assert len(attempts) == 1
    assert attempts[0]["outcome"] == "succeeded"
    assert attempts[0]["finished_at"] is not None
    assert attempts[0]["duration_ms"] is not None
    assert attempts[0]["duration_ms"] >= 0


async def test_stale_attempt_fencing_rejects_zombie_worker(grpc_env: GrpcEnv) -> None:
    org_id, api_key = await _create_org(grpc_env, "fencing")
    job_repo = JobRepository(grpc_env.pool)
    job = await job_repo.enqueue_job(
        org_id=org_id,
        queue="fence-q",
        payload={"step": 1},
        max_attempts=3,
    )
    metadata = _auth_metadata(api_key)

    async with grpc.aio.insecure_channel(grpc_env.addr) as channel:
        stub = dispatcher_pb2_grpc.DispatcherStub(channel)  # type: ignore[no-untyped-call]
        worker_a = await _register_worker(stub, api_key, "fence-q")
        claim_a = await stub.Claim(
            dispatcher_pb2.ClaimRequest(
                worker_id=worker_a,
                queues=["fence-q"],
                max_jobs=1,
                lease_s=30,
                wait_ms=0,
            ),
            metadata=metadata,
        )
        assert len(claim_a.jobs) == 1
        attempt_1 = str(claim_a.jobs[0].attempt_id)

        # Backdate lease expiry to test reaper + stale-attempt fencing deterministically.
        async with grpc_env.pool.acquire() as conn:
            await conn.execute(
                """
                UPDATE jobs
                SET lease_expires_at = now() - interval '1 second'
                WHERE org_id = $1 AND id = $2
                """,
                org_id,
                job.id,
            )

        reaped = await reap_expired_leases(grpc_env.pool, batch_size=100)
        assert any(item.id == job.id and item.status == JobStatus.SCHEDULED for item in reaped)

        attempts_after_reap = await _fetch_attempts(grpc_env, org_id, job.id)
        assert len(attempts_after_reap) == 1
        assert attempts_after_reap[0]["id"] == UUID(attempt_1)
        assert attempts_after_reap[0]["outcome"] == "lease_expired"

        # Bypass default jittered backoff so promote_due_jobs() runs deterministically.
        async with grpc_env.pool.acquire() as conn:
            await conn.execute(
                "UPDATE jobs SET run_at = now() WHERE org_id = $1 AND id = $2",
                org_id,
                job.id,
            )

        promoted = await promote_due_jobs(grpc_env.pool, batch_size=100)
        assert any(item.id == job.id and item.status == JobStatus.PENDING for item in promoted)

        worker_b = await _register_worker(stub, api_key, "fence-q")
        claim_b = await stub.Claim(
            dispatcher_pb2.ClaimRequest(
                worker_id=worker_b,
                queues=["fence-q"],
                max_jobs=1,
                lease_s=30,
                wait_ms=0,
            ),
            metadata=metadata,
        )
        assert len(claim_b.jobs) == 1
        attempt_2 = str(claim_b.jobs[0].attempt_id)
        assert claim_b.jobs[0].attempts == 2
        assert attempt_2 != attempt_1

        # Zombie Worker A sends Heartbeat, Complete, and Fail with stale attempt_1.
        hb_call = stub.Heartbeat(metadata=metadata)
        await hb_call.write(
            dispatcher_pb2.HeartbeatRequest(
                worker_id=worker_a,
                job_id=str(job.id),
                attempt_id=attempt_1,
                lease_s=30,
            )
        )
        await hb_call.done_writing()
        hb_responses = [resp async for resp in hb_call]
        assert len(hb_responses) == 1
        assert hb_responses[0].accepted is False
        assert hb_responses[0].stale is True

        stale_complete = await stub.Complete(
            dispatcher_pb2.CompleteRequest(
                worker_id=worker_a,
                job_id=str(job.id),
                attempt_id=attempt_1,
                result_json=b'{"zombie": true}',
            ),
            metadata=metadata,
        )
        assert stale_complete.accepted is False
        assert stale_complete.stale is True

        stale_fail = await stub.Fail(
            dispatcher_pb2.FailRequest(
                worker_id=worker_a,
                job_id=str(job.id),
                attempt_id=attempt_1,
                error="stale error",
                retryable=True,
            ),
            metadata=metadata,
        )
        assert stale_fail.accepted is False
        assert stale_fail.stale is True

        # Worker B's lease must remain completely untouched.
        mid_job = await job_repo.get_job(org_id, job.id)
        assert mid_job is not None
        assert mid_job.status == JobStatus.RUNNING
        assert mid_job.worker_id == UUID(worker_b)
        assert mid_job.current_attempt_id == UUID(attempt_2)

        good_complete = await stub.Complete(
            dispatcher_pb2.CompleteRequest(
                worker_id=worker_b,
                job_id=str(job.id),
                attempt_id=attempt_2,
                result_json=b'{"winner": "worker_b"}',
            ),
            metadata=metadata,
        )
        assert good_complete.accepted is True
        assert good_complete.stale is False

    final_job = await job_repo.get_job(org_id, job.id)
    assert final_job is not None
    assert final_job.status == JobStatus.SUCCEEDED
    assert final_job.result == {"winner": "worker_b"}

    attempts = await _fetch_attempts(grpc_env, org_id, job.id)
    assert len(attempts) == 2
    assert attempts[0]["outcome"] == "lease_expired"
    assert attempts[1]["outcome"] == "succeeded"


async def test_fail_retries_then_moves_to_dead(grpc_env: GrpcEnv) -> None:
    org_id, api_key = await _create_org(grpc_env, "retries")
    job_repo = JobRepository(grpc_env.pool)
    job = await job_repo.enqueue_job(
        org_id=org_id,
        queue="retry-q",
        payload={"n": 1},
        max_attempts=2,
    )
    metadata = _auth_metadata(api_key)

    async with grpc.aio.insecure_channel(grpc_env.addr) as channel:
        stub = dispatcher_pb2_grpc.DispatcherStub(channel)  # type: ignore[no-untyped-call]
        worker_id = await _register_worker(stub, api_key, "retry-q")

        claim_1 = await stub.Claim(
            dispatcher_pb2.ClaimRequest(
                worker_id=worker_id,
                queues=["retry-q"],
                max_jobs=1,
                lease_s=30,
                wait_ms=0,
            ),
            metadata=metadata,
        )
        assert len(claim_1.jobs) == 1
        fail_1 = await stub.Fail(
            dispatcher_pb2.FailRequest(
                worker_id=worker_id,
                job_id=str(job.id),
                attempt_id=str(claim_1.jobs[0].attempt_id),
                error="boom-1",
                retryable=True,
            ),
            metadata=metadata,
        )
        assert fail_1.accepted is True
        assert fail_1.stale is False
        assert fail_1.status == "scheduled"

        after_fail_1 = await job_repo.get_job(org_id, job.id)
        assert after_fail_1 is not None
        assert after_fail_1.status == JobStatus.SCHEDULED

        # Bypass default jittered backoff so promote_due_jobs() runs deterministically.
        async with grpc_env.pool.acquire() as conn:
            await conn.execute(
                "UPDATE jobs SET run_at = now() WHERE org_id = $1 AND id = $2",
                org_id,
                job.id,
            )

        promoted = await promote_due_jobs(grpc_env.pool, batch_size=100)
        assert any(item.id == job.id and item.status == JobStatus.PENDING for item in promoted)

        claim_2 = await stub.Claim(
            dispatcher_pb2.ClaimRequest(
                worker_id=worker_id,
                queues=["retry-q"],
                max_jobs=1,
                lease_s=30,
                wait_ms=0,
            ),
            metadata=metadata,
        )
        assert len(claim_2.jobs) == 1
        fail_2 = await stub.Fail(
            dispatcher_pb2.FailRequest(
                worker_id=worker_id,
                job_id=str(job.id),
                attempt_id=str(claim_2.jobs[0].attempt_id),
                error="boom-2",
                retryable=True,
            ),
            metadata=metadata,
        )
        assert fail_2.accepted is True
        assert fail_2.stale is False
        assert fail_2.status == "dead"

    final_job = await job_repo.get_job(org_id, job.id)
    assert final_job is not None
    assert final_job.status == JobStatus.DEAD
    assert final_job.finished_at is not None

    attempts = await _fetch_attempts(grpc_env, org_id, job.id)
    assert len(attempts) == 2
    assert attempts[0]["outcome"] == "retry"
    assert attempts[1]["outcome"] == "failed"


async def test_worker_graceful_drain_finishes_in_flight_and_fails_overdue(
    grpc_env: GrpcEnv,
) -> None:
    org_id, api_key = await _create_org(grpc_env, "drain")
    job_repo = JobRepository(grpc_env.pool)

    # Case A: in-flight job finishes within drain_timeout_s; new job is not claimed.
    job_1 = await job_repo.enqueue_job(org_id=org_id, queue="drain-ok", payload={"case": "a1"})
    started_a = asyncio.Event()
    stop_a = asyncio.Event()

    worker_a = Worker(
        addr=grpc_env.addr,
        api_key=api_key,
        queues=["drain-ok"],
        concurrency=2,
        lease_s=10,
        heartbeat_interval_s=2.0,
        wait_ms=100,
        drain_timeout_s=5.0,
    )

    @worker_a.handle("drain-ok")
    async def handle_drain_ok(ctx: JobContext, claimed: ClaimedJob) -> dict[str, int]:
        started_a.set()
        await asyncio.sleep(0.35)
        return {"done": 1}

    task_a = asyncio.create_task(worker_a.run(stop_event=stop_a))
    await asyncio.wait_for(started_a.wait(), timeout=10.0)
    stop_a.set()
    job_2 = await job_repo.enqueue_job(org_id=org_id, queue="drain-ok", payload={"case": "a2"})
    await asyncio.wait_for(task_a, timeout=10.0)

    db_job_1 = await job_repo.get_job(org_id, job_1.id)
    db_job_2 = await job_repo.get_job(org_id, job_2.id)
    assert db_job_1 is not None
    assert db_job_1.status == JobStatus.SUCCEEDED
    assert db_job_1.result == {"done": 1}
    assert db_job_2 is not None
    assert db_job_2.status == JobStatus.PENDING

    # Case B: in-flight job exceeds drain_timeout_s and fails retryably for quick reclaim.
    job_3 = await job_repo.enqueue_job(
        org_id=org_id,
        queue="drain-timeout",
        payload={"case": "b"},
        max_attempts=3,
    )
    started_b = asyncio.Event()
    never_set = asyncio.Event()
    stop_b = asyncio.Event()

    worker_b = Worker(
        addr=grpc_env.addr,
        api_key=api_key,
        queues=["drain-timeout"],
        concurrency=1,
        lease_s=10,
        heartbeat_interval_s=2.0,
        wait_ms=100,
        drain_timeout_s=0.3,
    )

    @worker_b.handle("drain-timeout")
    async def handle_drain_timeout(ctx: JobContext, claimed: ClaimedJob) -> None:
        started_b.set()
        await never_set.wait()

    task_b = asyncio.create_task(worker_b.run(stop_event=stop_b))
    await asyncio.wait_for(started_b.wait(), timeout=10.0)
    stop_b.set()
    await asyncio.wait_for(task_b, timeout=5.0)

    db_job_3 = await job_repo.get_job(org_id, job_3.id)
    assert db_job_3 is not None
    assert db_job_3.status == JobStatus.SCHEDULED
    assert db_job_3.last_error == "worker shutting down"

    attempts_3 = await _fetch_attempts(grpc_env, org_id, job_3.id)
    assert len(attempts_3) == 1
    assert attempts_3[0]["outcome"] == "retry"
