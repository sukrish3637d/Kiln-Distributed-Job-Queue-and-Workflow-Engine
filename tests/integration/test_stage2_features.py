import asyncio
import contextlib
import time
from datetime import datetime
from typing import Any
from uuid import UUID, uuid4

import grpc
import httpx
from kiln_sdk import ClaimedJob, Client, JobContext, Permanent, Retry, Worker

from kiln.api.app import create_app
from kiln.config import Settings
from kiln.scheduler.runner import SchedulerRunner
from kiln.v1 import dispatcher_pb2, dispatcher_pb2_grpc
from tests.conftest import GrpcEnv

_BOOTSTRAP_HEADERS = {"X-Bootstrap-Token": "test-bootstrap-token"}


async def _create_org_headers(client: httpx.AsyncClient, prefix: str) -> tuple[str, dict[str, str]]:
    resp = await client.post(
        "/v1/orgs",
        headers=_BOOTSTRAP_HEADERS,
        json={"name": f"{prefix}-{uuid4().hex[:8]}", "plan": "pro"},
    )
    assert resp.status_code == 201, resp.text
    api_key = str(resp.json()["api_key"])
    return api_key, {"Authorization": f"Bearer {api_key}"}


async def _poll_job_until(
    client: httpx.AsyncClient,
    headers: dict[str, str],
    job_id: str,
    target_statuses: set[str],
    *,
    timeout_s: float = 15.0,
) -> dict[str, Any]:
    deadline = time.monotonic() + timeout_s
    last_job: dict[str, Any] = {}
    while time.monotonic() < deadline:
        resp = await client.get(f"/v1/jobs/{job_id}", headers=headers)
        assert resp.status_code == 200, resp.text
        last_job = dict(resp.json())
        if last_job["status"] in target_statuses:
            return last_job
        await asyncio.sleep(0.1)
    raise AssertionError(
        f"Job {job_id} did not reach {target_statuses} within {timeout_s}s; "
        f"last status={last_job.get('status')}"
    )


async def test_idempotent_enqueue_and_concurrent_replay(client: httpx.AsyncClient) -> None:
    _, headers_a = await _create_org_headers(client, "idem-a")
    _, headers_b = await _create_org_headers(client, "idem-b")

    first = await client.post(
        "/v1/jobs",
        headers=headers_a,
        json={"queue": "emails", "payload": {"n": 1}, "idempotency_key": "idem-seq"},
    )
    assert first.status_code == 201, first.text
    assert "kiln-idempotent-replay" not in {k.lower() for k in first.headers}
    first_id = first.json()["id"]

    replay = await client.post(
        "/v1/jobs",
        headers=headers_a,
        json={"queue": "emails", "payload": {"n": 1}, "idempotency_key": "idem-seq"},
    )
    assert replay.status_code == 200, replay.text
    assert replay.headers.get("kiln-idempotent-replay") == "true"
    assert replay.json()["id"] == first_id

    concurrent_responses = await asyncio.gather(
        *(
            client.post(
                "/v1/jobs",
                headers=headers_a,
                json={"queue": "emails", "payload": {"n": 2}, "idempotency_key": "idem-conc"},
            )
            for _ in range(5)
        )
    )
    created = [r for r in concurrent_responses if r.status_code == 201]
    replayed = [r for r in concurrent_responses if r.status_code == 200]
    assert len(created) == 1
    assert len(replayed) == 4
    for r in replayed:
        assert r.headers.get("kiln-idempotent-replay") == "true"
    assert len({r.json()["id"] for r in concurrent_responses}) == 1
    conc_id = created[0].json()["id"]

    other_org = await client.post(
        "/v1/jobs",
        headers=headers_b,
        json={"queue": "emails", "payload": {"n": 2}, "idempotency_key": "idem-conc"},
    )
    assert other_org.status_code == 201, other_org.text
    assert other_org.json()["id"] != conc_id


async def test_poison_job_backoff_then_dlq_retry_and_re_die(
    client: httpx.AsyncClient,
    grpc_env: GrpcEnv,
) -> None:
    api_key, headers = await _create_org_headers(client, "poison")

    q_resp = await client.post(
        "/v1/queues",
        headers=headers,
        json={"name": "poison-q", "retry_base_s": 0.05, "retry_cap_s": 0.1},
    )
    assert q_resp.status_code == 201, q_resp.text

    sched_settings = Settings(
        database_url=grpc_env.postgres_url,
        reaper_interval_s=0.5,
        promote_interval_s=0.15,
        reaper_batch_size=100,
        promote_batch_size=100,
    )
    sched_stop = asyncio.Event()
    scheduler = SchedulerRunner(pool=grpc_env.pool, wakeup=None, settings=sched_settings)
    sched_task = asyncio.create_task(scheduler.run(sched_stop))

    def _start_poison_worker() -> tuple[asyncio.Event, asyncio.Task[None]]:
        stop_ev = asyncio.Event()
        w = Worker(
            addr=grpc_env.addr,
            api_key=api_key,
            queues=["poison-q"],
            concurrency=2,
            lease_s=5,
            heartbeat_interval_s=0.5,
            wait_ms=100,
            drain_timeout_s=3.0,
        )

        @w.handle("poison-q")
        async def handle_poison(ctx: JobContext, job: ClaimedJob) -> dict[str, bool]:
            if job.payload.get("poison"):
                raise RuntimeError("poison boom")
            return {"ok": True}

        return stop_ev, asyncio.create_task(w.run(stop_event=stop_ev))

    worker_stop, worker_task = _start_poison_worker()

    try:
        poison_resp = await client.post(
            "/v1/jobs",
            headers=headers,
            json={"queue": "poison-q", "payload": {"poison": True}, "max_attempts": 3},
        )
        assert poison_resp.status_code == 201, poison_resp.text
        poison_id = str(poison_resp.json()["id"])

        healthy_resp = await client.post(
            "/v1/jobs",
            headers=headers,
            json={"queue": "poison-q", "payload": {"poison": False}, "max_attempts": 3},
        )
        assert healthy_resp.status_code == 201, healthy_resp.text
        healthy_id = str(healthy_resp.json()["id"])

        healthy_done = await _poll_job_until(client, headers, healthy_id, {"succeeded"})
        assert healthy_done["result"] == {"ok": True}

        poison_dead = await _poll_job_until(client, headers, poison_id, {"dead"})
        assert poison_dead["attempt_count"] == 3
        assert [a["attempt_no"] for a in poison_dead["attempts"]] == [1, 2, 3]
        assert [a["outcome"] for a in poison_dead["attempts"]] == ["retry", "retry", "failed"]

        dlq_page = await client.get("/v1/dlq?queue=poison-q", headers=headers)
        assert dlq_page.status_code == 200, dlq_page.text
        assert any(item["job_id"] == poison_id for item in dlq_page.json()["items"])

        # Pause worker during :retry so Redis wakeup timeout cannot let it re-die early.
        worker_stop.set()
        await asyncio.wait_for(worker_task, timeout=10.0)

        retry_resp = await client.post(f"/v1/jobs/{poison_id}:retry", headers=headers)
        assert retry_resp.status_code == 200, retry_resp.text
        assert retry_resp.json()["status"] == "pending"
        assert retry_resp.json()["attempt_count"] == 0

        dlq_after_retry = await client.get("/v1/dlq?queue=poison-q", headers=headers)
        assert dlq_after_retry.status_code == 200
        assert all(item["job_id"] != poison_id for item in dlq_after_retry.json()["items"])

        async with grpc_env.pool.acquire() as conn:
            retried_at = await conn.fetchval(
                "SELECT retried_at FROM dead_letters WHERE job_id = $1",
                UUID(poison_id),
            )
            assert retried_at is not None

        worker_stop, worker_task = _start_poison_worker()

        poison_dead_2 = await _poll_job_until(client, headers, poison_id, {"dead"})
        assert poison_dead_2["attempt_count"] == 3
        assert [a["attempt_no"] for a in poison_dead_2["attempts"]] == [1, 2, 3, 4, 5, 6]

        dlq_redead = await client.get("/v1/dlq?queue=poison-q", headers=headers)
        assert dlq_redead.status_code == 200
        assert any(item["job_id"] == poison_id for item in dlq_redead.json()["items"])

        discard_resp = await client.post(f"/v1/dlq/{poison_id}:discard", headers=headers)
        assert discard_resp.status_code == 200, discard_resp.text
        assert discard_resp.json()["discarded_at"] is not None

        discard_again = await client.post(f"/v1/dlq/{poison_id}:discard", headers=headers)
        assert discard_again.status_code == 409

        dlq_after_discard = await client.get("/v1/dlq?queue=poison-q", headers=headers)
        assert dlq_after_discard.status_code == 200
        assert all(item["job_id"] != poison_id for item in dlq_after_discard.json()["items"])
    finally:
        worker_stop.set()
        with contextlib.suppress(TimeoutError, asyncio.CancelledError):
            await asyncio.wait_for(worker_task, timeout=10.0)
        sched_stop.set()
        with contextlib.suppress(TimeoutError, asyncio.CancelledError):
            await asyncio.wait_for(sched_task, timeout=5.0)


async def test_permanent_and_retry_after_exceptions(
    client: httpx.AsyncClient,
    grpc_env: GrpcEnv,
) -> None:
    api_key, headers = await _create_org_headers(client, "perm-retry")

    q_resp = await client.post(
        "/v1/queues",
        headers=headers,
        json={"name": "exc-q", "retry_base_s": 0.05, "retry_cap_s": 0.1},
    )
    assert q_resp.status_code == 201, q_resp.text

    sched_settings = Settings(
        database_url=grpc_env.postgres_url,
        reaper_interval_s=0.5,
        promote_interval_s=0.15,
    )
    sched_stop = asyncio.Event()
    scheduler = SchedulerRunner(pool=grpc_env.pool, wakeup=None, settings=sched_settings)
    sched_task = asyncio.create_task(scheduler.run(sched_stop))

    worker_stop = asyncio.Event()
    worker = Worker(
        addr=grpc_env.addr,
        api_key=api_key,
        queues=["exc-q"],
        concurrency=2,
        lease_s=5,
        heartbeat_interval_s=0.5,
        wait_ms=100,
        drain_timeout_s=3.0,
    )

    @worker.handle("exc-q")
    async def handle_exc(ctx: JobContext, job: ClaimedJob) -> dict[str, bool]:
        mode = job.payload.get("mode")
        if mode == "perm":
            raise Permanent("bad recipient")
        if mode == "retry_after" and job.attempts == 1:
            raise Retry("rate limited", after=0.6)
        return {"retried": True}

    worker_task = asyncio.create_task(worker.run(stop_event=worker_stop))

    try:
        perm_resp = await client.post(
            "/v1/jobs",
            headers=headers,
            json={"queue": "exc-q", "payload": {"mode": "perm"}, "max_attempts": 5},
        )
        assert perm_resp.status_code == 201
        perm_id = str(perm_resp.json()["id"])

        perm_dead = await _poll_job_until(client, headers, perm_id, {"dead"})
        assert perm_dead["attempt_count"] == 1

        dlq_detail = await client.get(f"/v1/dlq/{perm_id}", headers=headers)
        assert dlq_detail.status_code == 200, dlq_detail.text
        assert "bad recipient" in dlq_detail.json()["reason"]

        retry_resp = await client.post(
            "/v1/jobs",
            headers=headers,
            json={"queue": "exc-q", "payload": {"mode": "retry_after"}, "max_attempts": 3},
        )
        assert retry_resp.status_code == 201
        retry_id = str(retry_resp.json()["id"])

        retry_done = await _poll_job_until(client, headers, retry_id, {"succeeded"})
        assert retry_done["attempt_count"] == 2
        attempts = retry_done["attempts"]
        assert attempts[0]["outcome"] == "retry"
        assert attempts[1]["outcome"] == "succeeded"

        finished_1 = datetime.fromisoformat(attempts[0]["finished_at"])
        started_2 = datetime.fromisoformat(attempts[1]["started_at"])
        assert (started_2 - finished_1).total_seconds() >= 0.7
    finally:
        worker_stop.set()
        with contextlib.suppress(TimeoutError, asyncio.CancelledError):
            await asyncio.wait_for(worker_task, timeout=10.0)
        sched_stop.set()
        with contextlib.suppress(TimeoutError, asyncio.CancelledError):
            await asyncio.wait_for(sched_task, timeout=5.0)


async def test_end_to_end_cancellation_queued_and_running(
    client: httpx.AsyncClient,
    grpc_env: GrpcEnv,
) -> None:
    api_key, headers = await _create_org_headers(client, "cancel")

    # Case A: queued pending job cancellation + idempotency + 409 on terminal job.
    queued_resp = await client.post(
        "/v1/jobs",
        headers=headers,
        json={"queue": "cancel-q-queued", "payload": {"a": 1}},
    )
    assert queued_resp.status_code == 201
    queued_id = str(queued_resp.json()["id"])

    cancel_1 = await client.post(f"/v1/jobs/{queued_id}:cancel", headers=headers)
    assert cancel_1.status_code == 200, cancel_1.text
    assert cancel_1.json()["status"] == "cancelled"
    assert cancel_1.json()["cancel_requested"] is True
    assert cancel_1.json()["finished_at"] is not None

    cancel_2 = await client.post(f"/v1/jobs/{queued_id}:cancel", headers=headers)
    assert cancel_2.status_code == 200
    assert cancel_2.json()["status"] == "cancelled"

    # Case B: running job cooperative cancellation via Heartbeat + AckCancel, plus 409 on succeeded.
    started_running = asyncio.Event()
    worker_stop = asyncio.Event()
    worker = Worker(
        addr=grpc_env.addr,
        api_key=api_key,
        queues=["cancel-q-run"],
        concurrency=2,
        lease_s=10,
        heartbeat_interval_s=0.25,
        wait_ms=100,
        drain_timeout_s=5.0,
    )

    @worker.handle("cancel-q-run")
    async def handle_cancel_run(ctx: JobContext, job: ClaimedJob) -> dict[str, bool]:
        if job.payload.get("fast"):
            return {"done": True}
        started_running.set()
        await asyncio.wait_for(ctx.cancelled.wait(), timeout=10.0)
        await asyncio.sleep(1.0)
        return {"unreachable": True}

    worker_task = asyncio.create_task(worker.run(stop_event=worker_stop))
    try:
        fast_resp = await client.post(
            "/v1/jobs",
            headers=headers,
            json={"queue": "cancel-q-run", "payload": {"fast": True}},
        )
        assert fast_resp.status_code == 201
        fast_id = str(fast_resp.json()["id"])
        await _poll_job_until(client, headers, fast_id, {"succeeded"})

        cancel_succeeded = await client.post(f"/v1/jobs/{fast_id}:cancel", headers=headers)
        assert cancel_succeeded.status_code == 409

        run_resp = await client.post(
            "/v1/jobs",
            headers=headers,
            json={"queue": "cancel-q-run", "payload": {"fast": False}},
        )
        assert run_resp.status_code == 201
        run_id = str(run_resp.json()["id"])

        await asyncio.wait_for(started_running.wait(), timeout=10.0)
        cancel_running = await client.post(f"/v1/jobs/{run_id}:cancel", headers=headers)
        assert cancel_running.status_code == 200, cancel_running.text
        assert cancel_running.json()["status"] == "running"
        assert cancel_running.json()["cancel_requested"] is True

        cancelled_job = await _poll_job_until(client, headers, run_id, {"cancelled"})
        assert cancelled_job["finished_at"] is not None
        assert len(cancelled_job["attempts"]) == 1
        assert cancelled_job["attempts"][0]["outcome"] == "cancelled"
    finally:
        worker_stop.set()
        with contextlib.suppress(TimeoutError, asyncio.CancelledError):
            await asyncio.wait_for(worker_task, timeout=10.0)


async def test_queue_pause_resume_and_concurrency_limit(
    client: httpx.AsyncClient,
    grpc_env: GrpcEnv,
) -> None:
    api_key, headers = await _create_org_headers(client, "qpolicy")
    q_name = "capped-q"

    create_q = await client.post(
        "/v1/queues",
        headers=headers,
        json={"name": q_name, "max_concurrency": 2, "paused": True},
    )
    assert create_q.status_code == 201, create_q.text

    for i in range(4):
        r = await client.post(
            "/v1/jobs",
            headers=headers,
            json={"queue": q_name, "payload": {"i": i}},
        )
        assert r.status_code == 201

    metadata = (("authorization", f"Bearer {api_key}"),)
    async with grpc.aio.insecure_channel(grpc_env.addr) as channel:
        stub = dispatcher_pb2_grpc.DispatcherStub(channel)  # type: ignore[no-untyped-call]
        reg = await stub.Register(
            dispatcher_pb2.RegisterRequest(
                hostname="q-host",
                pid=101,
                queues=[q_name],
                concurrency=10,
                sdk_version="0.2.0",
            ),
            metadata=metadata,
        )
        worker_id = str(reg.worker_id)

        paused_claim = await stub.Claim(
            dispatcher_pb2.ClaimRequest(
                worker_id=worker_id,
                queues=[q_name],
                max_jobs=4,
                lease_s=30,
                wait_ms=0,
            ),
            metadata=metadata,
        )
        assert len(paused_claim.jobs) == 0

        resume_q = await client.patch(
            f"/v1/queues/{q_name}",
            headers=headers,
            json={"paused": False},
        )
        assert resume_q.status_code == 200, resume_q.text
        assert resume_q.json()["paused"] is False

        concurrent_claims = await asyncio.gather(
            *(
                stub.Claim(
                    dispatcher_pb2.ClaimRequest(
                        worker_id=worker_id,
                        queues=[q_name],
                        max_jobs=1,
                        lease_s=30,
                        wait_ms=0,
                    ),
                    metadata=metadata,
                )
                for _ in range(5)
            )
        )
        claimed_jobs = [job for resp in concurrent_claims for job in resp.jobs]
        assert len(claimed_jobs) == 2

        ack = await stub.Complete(
            dispatcher_pb2.CompleteRequest(
                worker_id=worker_id,
                job_id=claimed_jobs[0].job_id,
                attempt_id=claimed_jobs[0].attempt_id,
                result_json=b'{"done": true}',
            ),
            metadata=metadata,
        )
        assert ack.accepted is True

        next_claim = await stub.Claim(
            dispatcher_pb2.ClaimRequest(
                worker_id=worker_id,
                queues=[q_name],
                max_jobs=2,
                lease_s=30,
                wait_ms=0,
            ),
            metadata=metadata,
        )
        assert len(next_claim.jobs) == 1

    stats_resp = await client.get(f"/v1/queues/{q_name}/stats", headers=headers)
    assert stats_resp.status_code == 200, stats_resp.text
    stats = stats_resp.json()
    assert stats["depths"]["running"] == 2
    assert stats["depths"]["pending"] == 1
    assert stats["depths"]["succeeded"] == 1
    assert stats["dlq_depth"] == 0


async def test_cursor_pagination_cross_tenant_isolation_and_sdk_client(
    client: httpx.AsyncClient,
    grpc_env: GrpcEnv,
) -> None:
    api_key_a, headers_a = await _create_org_headers(client, "tenant-a")
    api_key_b, headers_b = await _create_org_headers(client, "tenant-b")

    # Enqueue 5 jobs in Org A and paginate with limit=2 across 3 pages.
    enqueued_a_ids: list[str] = []
    for i in range(5):
        resp = await client.post(
            "/v1/jobs",
            headers=headers_a,
            json={"queue": "q-page", "payload": {"idx": i}},
        )
        assert resp.status_code == 201
        enqueued_a_ids.append(str(resp.json()["id"]))

    collected_ids: list[str] = []
    cursor: str | None = None
    for page_no in range(3):
        url = "/v1/jobs?queue=q-page&limit=2" + (f"&cursor={cursor}" if cursor else "")
        page_resp = await client.get(url, headers=headers_a)
        assert page_resp.status_code == 200, page_resp.text
        page = page_resp.json()
        collected_ids.extend(item["id"] for item in page["items"])
        cursor = page["next_cursor"]
        if page_no < 2:
            assert cursor is not None
        else:
            assert cursor is None

    assert len(collected_ids) == 5
    assert set(collected_ids) == set(enqueued_a_ids)

    bad_cursor = await client.get("/v1/jobs?cursor=bad!!", headers=headers_a)
    assert bad_cursor.status_code == 400
    assert bad_cursor.headers["content-type"].startswith("application/problem+json")

    # Create a queue + DLQ entry in Org A and workers in both Org A and Org B.
    q_a_resp = await client.post(
        "/v1/queues",
        headers=headers_a,
        json={"name": "org-a-q"},
    )
    assert q_a_resp.status_code == 201

    dlq_job_resp = await client.post(
        "/v1/jobs",
        headers=headers_a,
        json={"queue": "org-a-q", "payload": {"die": True}, "max_attempts": 1},
    )
    assert dlq_job_resp.status_code == 201
    a_dlq_id = str(dlq_job_resp.json()["id"])

    async with grpc.aio.insecure_channel(grpc_env.addr) as channel:
        stub = dispatcher_pb2_grpc.DispatcherStub(channel)  # type: ignore[no-untyped-call]
        reg_a = await stub.Register(
            dispatcher_pb2.RegisterRequest(
                hostname="host-a",
                pid=11,
                queues=["org-a-q"],
                concurrency=1,
                sdk_version="0.2.0",
            ),
            metadata=(("authorization", f"Bearer {api_key_a}"),),
        )
        worker_a_id = str(reg_a.worker_id)
        claim_dlq = await stub.Claim(
            dispatcher_pb2.ClaimRequest(
                worker_id=worker_a_id,
                queues=["org-a-q"],
                max_jobs=1,
                lease_s=30,
                wait_ms=0,
            ),
            metadata=(("authorization", f"Bearer {api_key_a}"),),
        )
        assert len(claim_dlq.jobs) == 1
        fail_dlq = await stub.Fail(
            dispatcher_pb2.FailRequest(
                worker_id=worker_a_id,
                job_id=a_dlq_id,
                attempt_id=claim_dlq.jobs[0].attempt_id,
                error="fatal",
                retryable=False,
            ),
            metadata=(("authorization", f"Bearer {api_key_a}"),),
        )
        assert fail_dlq.status == "dead"

        reg_b = await stub.Register(
            dispatcher_pb2.RegisterRequest(
                hostname="host-b",
                pid=22,
                queues=["org-b-q"],
                concurrency=1,
                sdk_version="0.2.0",
            ),
            metadata=(("authorization", f"Bearer {api_key_b}"),),
        )
        worker_b_id = str(reg_b.worker_id)

    # Cross-tenant isolation from Org B must always return 404 (never 403).
    a_job_id = enqueued_a_ids[0]
    for method, path in (
        ("GET", f"/v1/jobs/{a_job_id}"),
        ("POST", f"/v1/jobs/{a_job_id}:cancel"),
        ("POST", f"/v1/jobs/{a_job_id}:retry"),
        ("GET", f"/v1/dlq/{a_dlq_id}"),
        ("POST", f"/v1/dlq/{a_dlq_id}:discard"),
    ):
        cross_resp = await client.request(method, path, headers=headers_b)
        assert cross_resp.status_code == 404, f"{method} {path} -> {cross_resp.status_code}"

    cross_patch = await client.patch(
        "/v1/queues/org-a-q",
        headers=headers_b,
        json={"paused": True},
    )
    assert cross_patch.status_code == 404

    workers_a_resp = await client.get("/v1/workers", headers=headers_a)
    assert workers_a_resp.status_code == 200
    worker_a_ids = {w["id"] for w in workers_a_resp.json()}
    assert worker_a_id in worker_a_ids
    assert worker_b_id not in worker_a_ids

    # Smoke-test kiln_sdk.Client directly against FastAPI via ASGITransport.
    sdk_app = create_app(
        Settings(
            database_url=grpc_env.postgres_url,
            bootstrap_token="test-bootstrap-token",
            db_pool_min=1,
            db_pool_max=5,
        )
    )
    async with (
        sdk_app.router.lifespan_context(sdk_app),
        Client(
            "http://testserver",
            api_key_a,
            transport=httpx.ASGITransport(app=sdk_app),
        ) as sdk_client,
    ):
        enq1 = await sdk_client.enqueue("sdk-q", {"x": 1}, idempotency_key="sdk-k1")
        assert enq1.replayed is False

        enq2 = await sdk_client.enqueue("sdk-q", {"x": 1}, idempotency_key="sdk-k1")
        assert enq2.replayed is True
        assert enq2.job["id"] == enq1.job["id"]

        got = await sdk_client.get_job(enq1.job["id"])
        assert got["attempts"] == []

        listed = await sdk_client.list_jobs(queue="sdk-q")
        assert any(item["id"] == enq1.job["id"] for item in listed["items"])

        cancelled = await sdk_client.cancel_job(enq1.job["id"])
        assert cancelled["status"] == "cancelled"

        stats = await sdk_client.queue_stats("sdk-q")
        assert stats["depths"]["cancelled"] >= 1

        workers = await sdk_client.list_workers()
        assert any(w["id"] == worker_a_id for w in workers)
