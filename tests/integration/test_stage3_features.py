import asyncio
import contextlib
import time
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

import grpc
import httpx
import orjson
from kiln_sdk import ClaimedJob, Client, JobContext, Permanent, Worker

from kiln.api.app import create_app
from kiln.auth.hashing import hash_secret
from kiln.auth.keys import generate_api_key, parse_api_key
from kiln.config import Settings
from kiln.queue.state import new_uuid7
from kiln.scheduler.cleanup import cleanup_expired_idempotency_keys
from kiln.scheduler.cron import fire_due_crons
from kiln.scheduler.dag import advance_pending_workflows
from kiln.store.repo_jobs import JobRepository
from kiln.store.repo_orgs import OrgRepository
from kiln.v1 import dispatcher_pb2, dispatcher_pb2_grpc
from tests.conftest import GrpcEnv

_BOOTSTRAP_HEADERS = {"X-Bootstrap-Token": "test-bootstrap-token"}


async def _create_org_headers(
    client: httpx.AsyncClient,
    prefix: str,
) -> tuple[UUID, str, dict[str, str]]:
    resp = await client.post(
        "/v1/orgs",
        headers=_BOOTSTRAP_HEADERS,
        json={"name": f"{prefix}-{uuid4().hex[:8]}", "plan": "pro"},
    )
    assert resp.status_code == 201, resp.text
    data = resp.json()
    org_id = UUID(str(data["org"]["id"]))
    api_key = str(data["api_key"])
    return org_id, api_key, {"Authorization": f"Bearer {api_key}"}


async def _poll_workflow_until(
    client: httpx.AsyncClient,
    headers: dict[str, str],
    wf_id: str,
    target_statuses: set[str],
    *,
    timeout_s: float = 20.0,
) -> dict[str, Any]:
    deadline = time.monotonic() + timeout_s
    last_wf: dict[str, Any] = {}
    while time.monotonic() < deadline:
        resp = await client.get(f"/v1/workflows/{wf_id}", headers=headers)
        assert resp.status_code == 200, resp.text
        last_wf = dict(resp.json())
        if last_wf["status"] in target_statuses:
            return last_wf
        await asyncio.sleep(0.1)
    raise AssertionError(
        f"Workflow {wf_id} did not reach {target_statuses} within {timeout_s}s; "
        f"last status={last_wf.get('status')}"
    )


async def _complete_claimed_batch(
    stub: Any,
    metadata: tuple[tuple[str, str], ...],
    worker_id: str,
    jobs: list[Any],
    sem: asyncio.Semaphore,
) -> None:
    async def _one(job: Any) -> None:
        async with sem:
            ack = await stub.Complete(
                dispatcher_pb2.CompleteRequest(
                    worker_id=worker_id,
                    job_id=job.job_id,
                    attempt_id=job.attempt_id,
                    result_json=orjson.dumps({"ok": True}),
                ),
                metadata=metadata,
            )
            assert ack.accepted is True

    await asyncio.gather(*(_one(j) for j in jobs))


async def test_priority_ordering_fifo_and_aging(grpc_env: GrpcEnv) -> None:
    org_repo = OrgRepository(grpc_env.pool)
    org, _ = await org_repo.create_org_with_admin_key(
        name=f"prio-{uuid4().hex[:8]}",
        plan="pro",
    )
    job_repo = JobRepository(grpc_env.pool)

    low = await job_repo.enqueue_job(
        org_id=org.id, queue="prio", payload={"tag": "low"}, priority=1
    )
    mid = await job_repo.enqueue_job(
        org_id=org.id, queue="prio", payload={"tag": "mid"}, priority=5
    )
    high_1 = await job_repo.enqueue_job(
        org_id=org.id, queue="prio", payload={"tag": "high_1"}, priority=9
    )
    await asyncio.sleep(0.01)
    high_2 = await job_repo.enqueue_job(
        org_id=org.id, queue="prio", payload={"tag": "high_2"}, priority=9
    )

    claimed: list[UUID] = []
    for _ in range(4):
        batch = await job_repo.claim_jobs(
            org_id=org.id,
            queues=["prio"],
            limit=1,
            worker_id=new_uuid7(),
            lease_seconds=30,
            priority_aging_minutes=0.0,
        )
        assert len(batch) == 1
        claimed.append(batch[0].id)
    assert claimed == [high_1.id, high_2.id, mid.id, low.id]

    aged_low = await job_repo.enqueue_job(
        org_id=org.id, queue="aging", payload={"tag": "aged_low"}, priority=1
    )
    fresh_high = await job_repo.enqueue_job(
        org_id=org.id, queue="aging", payload={"tag": "fresh_high"}, priority=9
    )
    async with grpc_env.pool.acquire() as conn:
        await conn.execute(
            "UPDATE jobs SET run_at = now() - interval '10 minutes' WHERE org_id = $1 AND id = $2",
            org.id,
            aged_low.id,
        )

    aged_claimed: list[UUID] = []
    for _ in range(2):
        batch = await job_repo.claim_jobs(
            org_id=org.id,
            queues=["aging"],
            limit=1,
            worker_id=new_uuid7(),
            lease_seconds=30,
            priority_aging_minutes=1.0,
        )
        assert len(batch) == 1
        aged_claimed.append(batch[0].id)
    assert aged_claimed == [aged_low.id, fresh_high.id]


async def test_dag_fan_out_fan_in_conditions_and_continue_on_failure(
    client: httpx.AsyncClient,
    grpc_env: GrpcEnv,
) -> None:
    _, api_key_a, headers_a = await _create_org_headers(client, "dag-a")
    _, _, headers_b = await _create_org_headers(client, "dag-b")

    started_at: dict[str, float] = {}
    finished_at: dict[str, float] = {}

    worker_stop = asyncio.Event()
    worker = Worker(
        addr=grpc_env.addr,
        api_key=api_key_a,
        queues=["dag-q"],
        concurrency=4,
        lease_s=5,
        heartbeat_interval_s=0.4,
        wait_ms=100,
    )

    @worker.handle("dag-q")
    async def handle_dag(ctx: JobContext, job: ClaimedJob) -> dict[str, Any]:
        tag = str(job.payload.get("tag", ""))
        started_at[tag] = time.monotonic()
        await asyncio.sleep(0.02)
        if tag == "fail_step":
            raise Permanent("boom")
        if tag == "fail_opt":
            raise Permanent("soft")
        finished_at[tag] = time.monotonic()
        if tag == "load":
            return {"rows": 42}
        return {"tag": tag}

    worker_task = asyncio.create_task(worker.run(stop_event=worker_stop))
    try:
        # 1. Diamond + conditions
        wf1_resp = await client.post(
            "/v1/workflows",
            headers=headers_a,
            json={
                "name": "etl-diamond",
                "steps": [
                    {"key": "extract", "queue": "dag-q", "payload": {"tag": "extract"}},
                    {
                        "key": "transform_a",
                        "queue": "dag-q",
                        "depends_on": ["extract"],
                        "payload": {"tag": "transform_a"},
                    },
                    {
                        "key": "transform_b",
                        "queue": "dag-q",
                        "depends_on": ["extract"],
                        "payload": {"tag": "transform_b"},
                    },
                    {
                        "key": "load",
                        "queue": "dag-q",
                        "depends_on": ["transform_a", "transform_b"],
                        "payload": {"tag": "load"},
                    },
                    {
                        "key": "notify_run",
                        "queue": "dag-q",
                        "depends_on": ["load"],
                        "condition": {"gt": ["$.load.result.rows", 0]},
                        "payload": {"tag": "notify_run"},
                    },
                    {
                        "key": "notify_skip",
                        "queue": "dag-q",
                        "depends_on": ["load"],
                        "condition": {"eq": ["$.load.result.rows", 0]},
                        "payload": {"tag": "notify_skip"},
                    },
                    {
                        "key": "after_skip",
                        "queue": "dag-q",
                        "depends_on": ["notify_skip"],
                        "payload": {"tag": "after_skip"},
                    },
                ],
            },
        )
        assert wf1_resp.status_code == 201, wf1_resp.text
        wf1_id = str(wf1_resp.json()["id"])
        wf1 = await _poll_workflow_until(client, headers_a, wf1_id, {"succeeded"})
        steps1 = {s["step_key"]: s for s in wf1["steps"]}

        for key in ("extract", "transform_a", "transform_b", "load", "notify_run", "after_skip"):
            assert steps1[key]["status"] == "succeeded"
        assert steps1["notify_skip"]["status"] == "skipped"

        skipped_job_resp = await client.get(
            f"/v1/jobs/{steps1['notify_skip']['job_id']}", headers=headers_a
        )
        assert skipped_job_resp.status_code == 200
        assert skipped_job_resp.json()["status"] == "cancelled"
        assert skipped_job_resp.json()["cancel_requested"] is False

        assert started_at["transform_a"] >= finished_at["extract"]
        assert started_at["transform_b"] >= finished_at["extract"]

        # 2. Blocking failure propagation
        wf2_resp = await client.post(
            "/v1/workflows",
            headers=headers_a,
            json={
                "name": "fail-cascade",
                "steps": [
                    {
                        "key": "fail_step",
                        "queue": "dag-q",
                        "max_attempts": 1,
                        "payload": {"tag": "fail_step"},
                    },
                    {
                        "key": "blocked_child",
                        "queue": "dag-q",
                        "depends_on": ["fail_step"],
                        "payload": {"tag": "blocked_child"},
                    },
                ],
            },
        )
        assert wf2_resp.status_code == 201
        wf2 = await _poll_workflow_until(client, headers_a, str(wf2_resp.json()["id"]), {"failed"})
        steps2 = {s["step_key"]: s for s in wf2["steps"]}
        assert steps2["fail_step"]["status"] == "failed"
        assert steps2["blocked_child"]["status"] == "cancelled"

        # 3. continue_on_failure allows recovery step to run & workflow to succeed
        wf3_resp = await client.post(
            "/v1/workflows",
            headers=headers_a,
            json={
                "name": "soft-fail",
                "steps": [
                    {
                        "key": "fail_opt",
                        "queue": "dag-q",
                        "continue_on_failure": True,
                        "payload": {"tag": "fail_opt"},
                    },
                    {
                        "key": "recover_step",
                        "queue": "dag-q",
                        "depends_on": ["fail_opt"],
                        "continue_on_failure": True,
                        "payload": {"tag": "recover_step"},
                    },
                ],
            },
        )
        assert wf3_resp.status_code == 201
        wf3 = await _poll_workflow_until(
            client, headers_a, str(wf3_resp.json()["id"]), {"succeeded"}
        )
        steps3 = {s["step_key"]: s for s in wf3["steps"]}
        assert steps3["fail_opt"]["status"] == "failed"
        assert steps3["recover_step"]["status"] == "succeeded"

        # 4. Invalid cycle -> 400 Problem Detail; oversized payload -> 413; Org B -> 404
        bad_cycle = await client.post(
            "/v1/workflows",
            headers=headers_a,
            json={
                "name": "cycle",
                "steps": [
                    {"key": "a", "queue": "dag-q", "depends_on": ["b"]},
                    {"key": "b", "queue": "dag-q", "depends_on": ["a"]},
                ],
            },
        )
        assert bad_cycle.status_code == 400
        assert bad_cycle.headers["content-type"].startswith("application/problem+json")
        assert "invalid-workflow" in bad_cycle.json()["type"]

        oversized = await client.post(
            "/v1/workflows",
            headers=headers_a,
            json={
                "name": "too-big",
                "steps": [{"key": "big", "queue": "dag-q", "payload": {"x": "a" * 270_000}}],
            },
        )
        assert oversized.status_code == 413
        assert oversized.headers["content-type"].startswith("application/problem+json")

        assert (await client.get(f"/v1/workflows/{wf1_id}", headers=headers_b)).status_code == 404
        assert (
            await client.post(f"/v1/workflows/{wf1_id}:cancel", headers=headers_b)
        ).status_code == 404
    finally:
        worker_stop.set()
        await worker_task


async def test_dag_workflow_cancellation_queued_and_running(
    client: httpx.AsyncClient,
    grpc_env: GrpcEnv,
) -> None:
    _, api_key, headers = await _create_org_headers(client, "wf-cancel")
    s1_started = asyncio.Event()

    worker_stop = asyncio.Event()
    worker = Worker(
        addr=grpc_env.addr,
        api_key=api_key,
        queues=["wf-cancel"],
        concurrency=2,
        lease_s=10,
        heartbeat_interval_s=0.2,
        wait_ms=100,
    )

    @worker.handle("wf-cancel")
    async def handle_cancel_wf(ctx: JobContext, job: ClaimedJob) -> dict[str, bool]:
        if job.payload.get("step") == "s1":
            s1_started.set()
            await asyncio.wait_for(ctx.cancelled.wait(), timeout=10.0)
            await asyncio.sleep(5.0)
        return {"ok": True}

    worker_task = asyncio.create_task(worker.run(stop_event=worker_stop))
    try:
        wf_resp = await client.post(
            "/v1/workflows",
            headers=headers,
            json={
                "name": "cancel-wf",
                "steps": [
                    {"key": "s1", "queue": "wf-cancel", "payload": {"step": "s1"}},
                    {"key": "s2", "queue": "wf-cancel", "depends_on": ["s1"]},
                    {"key": "s3", "queue": "wf-cancel", "depends_on": ["s2"]},
                ],
            },
        )
        assert wf_resp.status_code == 201
        wf_id = str(wf_resp.json()["id"])

        await asyncio.wait_for(s1_started.wait(), timeout=10.0)

        cancel_resp = await client.post(f"/v1/workflows/{wf_id}:cancel", headers=headers)
        assert cancel_resp.status_code == 200, cancel_resp.text
        cancel_data = cancel_resp.json()
        assert cancel_data["status"] == "cancelled"
        steps = {s["step_key"]: s for s in cancel_data["steps"]}
        assert steps["s2"]["status"] == "cancelled"
        assert steps["s3"]["status"] == "cancelled"
        s1_job_id = str(steps["s1"]["job_id"])

        # Wait for running s1 to AckCancel cooperatively
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline:
            wf_now = (await client.get(f"/v1/workflows/{wf_id}", headers=headers)).json()
            s1_now = next(s for s in wf_now["steps"] if s["step_key"] == "s1")
            if s1_now["status"] == "cancelled":
                break
            await asyncio.sleep(0.1)
        else:
            job_dbg = (await client.get(f"/v1/jobs/{s1_job_id}", headers=headers)).json()
            raise AssertionError(
                f"s1 step did not transition to cancelled via AckCancel; "
                f"wf={wf_now}, job_status={job_dbg.get('status')}, "
                f"cancel_requested={job_dbg.get('cancel_requested')}, "
                f"attempts={job_dbg.get('attempts')}"
            )

        job_resp = await client.get(f"/v1/jobs/{s1_job_id}", headers=headers)
        assert job_resp.status_code == 200
        job_data = job_resp.json()
        assert job_data["status"] == "cancelled"
        assert job_data["attempts"][0]["outcome"] == "cancelled"
    finally:
        worker_stop.set()
        await worker_task


async def test_wide_fan_out_defers_to_scheduler_dag_loop(
    client: httpx.AsyncClient,
    grpc_env: GrpcEnv,
) -> None:
    _, api_key, headers = await _create_org_headers(client, "wide-dag")
    steps = [{"key": "fanout", "queue": "wide-root"}] + [
        {"key": f"child_{i:02d}", "queue": "wide-child", "depends_on": ["fanout"]}
        for i in range(55)
    ]
    wf_resp = await client.post(
        "/v1/workflows",
        headers=headers,
        json={"name": "wide-55", "steps": steps},
    )
    assert wf_resp.status_code == 201, wf_resp.text
    wf_id = str(wf_resp.json()["id"])

    metadata = (("authorization", f"Bearer {api_key}"),)
    async with grpc.aio.insecure_channel(grpc_env.addr) as channel:
        stub = dispatcher_pb2_grpc.DispatcherStub(channel)
        reg = await stub.Register(
            dispatcher_pb2.RegisterRequest(
                hostname="wide-host",
                pid=101,
                queues=["wide-root", "wide-child"],
                concurrency=50,
                sdk_version="0.3.0",
            ),
            metadata=metadata,
        )
        claim_root = await stub.Claim(
            dispatcher_pb2.ClaimRequest(
                worker_id=reg.worker_id,
                queues=["wide-root"],
                max_jobs=1,
                lease_s=30,
                wait_ms=0,
            ),
            metadata=metadata,
        )
        assert len(claim_root.jobs) == 1
        ack_root = await stub.Complete(
            dispatcher_pb2.CompleteRequest(
                worker_id=reg.worker_id,
                job_id=claim_root.jobs[0].job_id,
                attempt_id=claim_root.jobs[0].attempt_id,
                result_json=b"{}",
            ),
            metadata=metadata,
        )
        assert ack_root.accepted is True

        # Inline advancement must have deferred (>= 50 children)
        wf_mid = (await client.get(f"/v1/workflows/{wf_id}", headers=headers)).json()
        assert wf_mid["needs_advance"] is True
        assert wf_mid["status"] == "running"
        assert all(
            s["status"] == "blocked" for s in wf_mid["steps"] if s["step_key"] != "fanout"
        )

        # Scheduler sweep advances all 55 children
        advanced = await advance_pending_workflows(grpc_env.pool, batch_size=50)
        assert advanced == 1

        wf_ready = (await client.get(f"/v1/workflows/{wf_id}", headers=headers)).json()
        assert wf_ready["needs_advance"] is False
        assert all(
            s["status"] == "pending" for s in wf_ready["steps"] if s["step_key"] != "fanout"
        )

        sem = asyncio.Semaphore(12)
        completed_children = 0
        while completed_children < 55:
            batch = await stub.Claim(
                dispatcher_pb2.ClaimRequest(
                    worker_id=reg.worker_id,
                    queues=["wide-child"],
                    max_jobs=50,
                    lease_s=30,
                    wait_ms=0,
                ),
                metadata=metadata,
            )
            if not batch.jobs:
                break
            await _complete_claimed_batch(stub, metadata, reg.worker_id, list(batch.jobs), sem)
            completed_children += len(batch.jobs)

    assert completed_children == 55
    wf_done = (await client.get(f"/v1/workflows/{wf_id}", headers=headers)).json()
    assert wf_done["status"] == "succeeded"


async def test_1000_step_dag_completes_correctly(
    client: httpx.AsyncClient,
    grpc_env: GrpcEnv,
) -> None:
    org_id, api_key, headers = await _create_org_headers(client, "mesh-1000")
    steps: list[dict[str, Any]] = []
    for layer in range(10):
        for idx in range(100):
            deps = [] if layer == 0 else [f"l{layer - 1}_{idx}", f"l{layer - 1}_{(idx + 1) % 100}"]
            steps.append({"key": f"l{layer}_{idx}", "queue": "mesh-1000", "depends_on": deps})

    t_start = time.monotonic()
    wf_resp = await client.post(
        "/v1/workflows",
        headers=headers,
        json={"name": "mesh-1000", "steps": steps},
    )
    assert wf_resp.status_code == 201, wf_resp.text
    wf_id = str(wf_resp.json()["id"])
    assert wf_resp.json()["total_steps"] == 1000

    metadata = (("authorization", f"Bearer {api_key}"),)
    sem = asyncio.Semaphore(12)
    completed_total = 0

    async with grpc.aio.insecure_channel(grpc_env.addr) as channel:
        stub = dispatcher_pb2_grpc.DispatcherStub(channel)
        reg = await stub.Register(
            dispatcher_pb2.RegisterRequest(
                hostname="mesh-worker",
                pid=202,
                queues=["mesh-1000"],
                concurrency=50,
                sdk_version="0.3.0",
            ),
            metadata=metadata,
        )
        while completed_total < 1000:
            batch = await stub.Claim(
                dispatcher_pb2.ClaimRequest(
                    worker_id=reg.worker_id,
                    queues=["mesh-1000"],
                    max_jobs=50,
                    lease_s=60,
                    wait_ms=100,
                ),
                metadata=metadata,
            )
            if not batch.jobs:
                await asyncio.sleep(0.02)
                continue
            await _complete_claimed_batch(stub, metadata, reg.worker_id, list(batch.jobs), sem)
            completed_total += len(batch.jobs)

    elapsed_s = time.monotonic() - t_start
    print(f"\n[Stage 3 Benchmark] 1,000-step DAG completed in {elapsed_s:.3f}s")

    wf_done = (await client.get(f"/v1/workflows/{wf_id}", headers=headers)).json()
    assert wf_done["status"] == "succeeded"
    assert wf_done["total_steps"] == 1000
    assert all(s["status"] == "succeeded" for s in wf_done["steps"])

    async with grpc_env.pool.acquire() as conn:
        succeeded_jobs = int(
            await conn.fetchval(
                "SELECT count(*)::integer FROM jobs "
                "WHERE org_id = $1 AND workflow_id = $2 AND status = 'succeeded'",
                org_id,
                UUID(wf_id),
            )
        )
    assert succeeded_jobs == 1000


async def test_cron_crud_rbac_and_idempotent_fire_and_cleanup(
    client: httpx.AsyncClient,
    grpc_env: GrpcEnv,
) -> None:
    org_a_id, admin_key_a, admin_headers_a = await _create_org_headers(client, "cron-a")
    _, _, admin_headers_b = await _create_org_headers(client, "cron-b")

    # Mint developer and viewer keys directly for Org A
    dev_token = generate_api_key()
    view_token = generate_api_key()
    dev_parsed = parse_api_key(dev_token)
    view_parsed = parse_api_key(view_token)
    assert dev_parsed is not None and view_parsed is not None
    dev_prefix, dev_secret = dev_parsed
    view_prefix, view_secret = view_parsed
    dev_hash, view_hash = await asyncio.gather(hash_secret(dev_secret), hash_secret(view_secret))
    async with grpc_env.pool.acquire() as conn:
        await conn.execute(
            "INSERT INTO api_keys (id, org_id, prefix, key_hash, role) VALUES ($1, $2, $3, $4, $5)",
            new_uuid7(),
            org_a_id,
            dev_prefix,
            dev_hash,
            "developer",
        )
        await conn.execute(
            "INSERT INTO api_keys (id, org_id, prefix, key_hash, role) VALUES ($1, $2, $3, $4, $5)",
            new_uuid7(),
            org_a_id,
            view_prefix,
            view_hash,
            "viewer",
        )

    dev_headers = {"Authorization": f"Bearer {dev_token}"}
    view_headers = {"Authorization": f"Bearer {view_token}"}

    # RBAC: non-admins receive 403 on /v1/crons
    assert (await client.get("/v1/crons", headers=dev_headers)).status_code == 403
    assert (await client.get("/v1/crons", headers=view_headers)).status_code == 403
    assert (
        await client.post(
            "/v1/crons",
            headers=dev_headers,
            json={"name": "c1", "queue": "q", "cron_expr": "@every 60s"},
        )
    ).status_code == 403

    # Admin CRUD, 409 duplicate, 400 invalid expr/tz, 404 cross-tenant
    bad_expr = await client.post(
        "/v1/crons",
        headers=admin_headers_a,
        json={"name": "bad", "queue": "q", "cron_expr": "@every 0s"},
    )
    assert bad_expr.status_code == 400

    bad_tz = await client.post(
        "/v1/crons",
        headers=admin_headers_a,
        json={"name": "bad-tz", "queue": "q", "cron_expr": "* * * * *", "timezone": "Mars/Phobos"},
    )
    assert bad_tz.status_code == 400

    c_resp = await client.post(
        "/v1/crons",
        headers=admin_headers_a,
        json={"name": "heartbeat-cron", "queue": "cron-q", "cron_expr": "@every 60s"},
    )
    assert c_resp.status_code == 201, c_resp.text
    cron_id = str(c_resp.json()["id"])

    dup = await client.post(
        "/v1/crons",
        headers=admin_headers_a,
        json={"name": "heartbeat-cron", "queue": "cron-q", "cron_expr": "@every 60s"},
    )
    assert dup.status_code == 409

    assert (await client.get(f"/v1/crons/{cron_id}", headers=admin_headers_b)).status_code == 404
    assert (
        await client.patch(f"/v1/crons/{cron_id}", headers=admin_headers_b, json={"enabled": False})
    ).status_code == 404
    assert (await client.delete(f"/v1/crons/{cron_id}", headers=admin_headers_b)).status_code == 404

    paused = await client.patch(
        f"/v1/crons/{cron_id}", headers=admin_headers_a, json={"enabled": False}
    )
    assert paused.status_code == 200 and paused.json()["enabled"] is False
    resumed = await client.patch(
        f"/v1/crons/{cron_id}", headers=admin_headers_a, json={"enabled": True}
    )
    assert resumed.status_code == 200 and resumed.json()["enabled"] is True

    # Backdate next_run_at and run fire_due_crons twice -> exactly 1 job created
    async with grpc_env.pool.acquire() as conn:
        await conn.execute(
            "UPDATE cron_jobs SET next_run_at = now() - interval '2 minutes' "
            "WHERE org_id = $1 AND id = $2",
            org_a_id,
            UUID(cron_id),
        )
    fired_1 = await fire_due_crons(grpc_env.pool, batch_size=100)
    fired_2 = await fire_due_crons(grpc_env.pool, batch_size=100)
    assert sum(1 for f in fired_1 if f.cron_id == UUID(cron_id) and f.enqueued) == 1
    assert sum(1 for f in fired_2 if f.cron_id == UUID(cron_id)) == 0

    after_fire = (await client.get(f"/v1/crons/{cron_id}", headers=admin_headers_a)).json()
    assert datetime.fromisoformat(after_fire["next_run_at"]) > datetime.now(UTC)

    cron_jobs_list = (
        await client.get("/v1/jobs?queue=cron-q", headers=admin_headers_a)
    ).json()["items"]
    assert len(cron_jobs_list) == 1

    del_resp = await client.delete(f"/v1/crons/{cron_id}", headers=admin_headers_a)
    assert del_resp.status_code == 204

    # Smoke-test kiln_sdk.Client Stage 3 workflow & cron methods against real FastAPI app
    sdk_app = create_app(
        Settings(
            database_url=grpc_env.postgres_url,
            bootstrap_token="test-bootstrap-token",
            db_pool_min=1,
            db_pool_max=4,
        )
    )
    async with (
        sdk_app.router.lifespan_context(sdk_app),
        Client(
            "http://testserver",
            admin_key_a,
            transport=httpx.ASGITransport(app=sdk_app),
        ) as sdk_client,
    ):
        wf_created = await sdk_client.submit_workflow(
            {"name": "sdk-wf", "steps": [{"key": "only", "queue": "sdk-q"}]}
        )
        wf_got = await sdk_client.get_workflow(wf_created["id"])
        assert wf_got["id"] == wf_created["id"]
        assert len((await sdk_client.list_workflows(limit=10))["items"]) >= 1
        wf_cancelled = await sdk_client.cancel_workflow(wf_created["id"])
        assert wf_cancelled["status"] == "cancelled"

        c_sdk = await sdk_client.create_cron("sdk-cron", "sdk-q", "@every 5m")
        assert (await sdk_client.get_cron(c_sdk["id"]))["name"] == "sdk-cron"
        assert len((await sdk_client.list_crons(enabled=True))["items"]) >= 1
        assert (await sdk_client.update_cron(c_sdk["id"], enabled=False))["enabled"] is False
        await sdk_client.delete_cron(c_sdk["id"])

    # 7-day idempotency key cleanup sweep
    old_done = await client.post(
        "/v1/jobs",
        headers=admin_headers_a,
        json={"queue": "clean-q", "payload": {"n": 1}, "idempotency_key": "clean-old"},
    )
    recent_done = await client.post(
        "/v1/jobs",
        headers=admin_headers_a,
        json={"queue": "clean-q", "payload": {"n": 2}, "idempotency_key": "clean-recent"},
    )
    pending_job = await client.post(
        "/v1/jobs",
        headers=admin_headers_a,
        json={"queue": "clean-q", "payload": {"n": 3}, "idempotency_key": "clean-pending"},
    )
    assert old_done.status_code == 201
    assert recent_done.status_code == 201
    assert pending_job.status_code == 201
    old_id = old_done.json()["id"]

    async with grpc_env.pool.acquire() as conn:
        await conn.execute(
            "UPDATE jobs SET status = 'succeeded', finished_at = $3 "
            "WHERE org_id = $1 AND id = $2",
            org_a_id,
            UUID(old_id),
            datetime.now(UTC) - timedelta(days=8),
        )
        await conn.execute(
            "UPDATE jobs SET status = 'succeeded', finished_at = $3 "
            "WHERE org_id = $1 AND id = $2",
            org_a_id,
            UUID(str(recent_done.json()["id"])),
            datetime.now(UTC) - timedelta(days=2),
        )

    cleared = await cleanup_expired_idempotency_keys(
        grpc_env.pool, retention_days=7, batch_size=100
    )
    assert cleared >= 1

    re_old = await client.post(
        "/v1/jobs",
        headers=admin_headers_a,
        json={"queue": "clean-q", "payload": {"n": 1}, "idempotency_key": "clean-old"},
    )
    assert re_old.status_code == 201
    assert re_old.json()["id"] != old_id

    re_recent = await client.post(
        "/v1/jobs",
        headers=admin_headers_a,
        json={"queue": "clean-q", "payload": {"n": 2}, "idempotency_key": "clean-recent"},
    )
    assert re_recent.status_code == 200
    assert re_recent.json()["id"] == recent_done.json()["id"]

    re_pending = await client.post(
        "/v1/jobs",
        headers=admin_headers_a,
        json={"queue": "clean-q", "payload": {"n": 3}, "idempotency_key": "clean-pending"},
    )
    assert re_pending.status_code == 200
    assert re_pending.json()["id"] == pending_job.json()["id"]
    with contextlib.suppress(Exception):
        pass
