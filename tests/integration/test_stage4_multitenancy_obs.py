import asyncio
import re
from collections.abc import AsyncIterator
from typing import Any
from uuid import UUID, uuid4

import grpc
import httpx
import pytest
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from kiln.api.app import create_app
from kiln.config import Settings
from kiln.observability.tracing import (
    extract_trace_context,
    get_tracer,
    init_tracing,
    inject_trace_meta,
    shutdown_tracing,
)
from kiln.store.pool import create_pool
from kiln.v1 import dispatcher_pb2, dispatcher_pb2_grpc
from tests.conftest import GrpcEnv

_BOOTSTRAP_HEADERS = {"X-Bootstrap-Token": "test-bootstrap-token"}


async def _bootstrap_org(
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
    raw_key = str(data["api_key"])
    return org_id, raw_key, {"Authorization": f"Bearer {raw_key}"}


async def _create_role_key(
    client: httpx.AsyncClient,
    admin_headers: dict[str, str],
    role: str,
) -> tuple[str, str, dict[str, str]]:
    resp = await client.post(
        "/v1/api-keys",
        headers=admin_headers,
        json={"role": role},
    )
    assert resp.status_code == 201, resp.text
    data = resp.json()
    raw_key = str(data["api_key"])
    return str(data["id"]), raw_key, {"Authorization": f"Bearer {raw_key}"}


def _bearer_meta(raw_key: str) -> tuple[tuple[str, str], ...]:
    return (("authorization", f"Bearer {raw_key}"),)


@pytest.fixture
async def local_app_client(
    postgres_url: str,
) -> AsyncIterator[tuple[Any, httpx.AsyncClient]]:
    settings = Settings(
        database_url=postgres_url,
        redis_url="redis://127.0.0.1:6399/0",
        bootstrap_token="test-bootstrap-token",
        db_pool_min=1,
        db_pool_max=10,
        rate_limit_enabled=True,
        rate_limit_local_fallback=True,
    )
    app = create_app(settings)
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://testserver",
        ) as async_client,
    ):
        yield app, async_client


async def test_rbac_truth_table_and_cross_tenant_404(
    client: httpx.AsyncClient,
    grpc_env: GrpcEnv,
) -> None:
    # Public & operational endpoints
    for path in ("/healthz", "/readyz", "/metrics"):
        res = await client.get(path)
        assert res.status_code == 200, (path, res.text)

    # Bootstrap endpoint rejects missing/bad token and bearer-only callers
    org_payload = {"name": f"rbac-unauth-{uuid4().hex[:8]}", "plan": "free"}
    assert (await client.post("/v1/orgs", json=org_payload)).status_code == 401

    org_a_id, admin_a_raw, admin_a = await _bootstrap_org(client, "rbac-a")
    _, dev_a_raw, dev_a = await _create_role_key(client, admin_a, "developer")
    _, viewer_a_raw, viewer_a = await _create_role_key(client, admin_a, "viewer")
    _, admin_b_raw, admin_b = await _bootstrap_org(client, "rbac-b")

    for hdrs in (admin_a, dev_a, viewer_a):
        assert (await client.post("/v1/orgs", headers=hdrs, json=org_payload)).status_code == 401

    # Seed Org A resources (job, dead job, queue, workflow, cron, extra key)
    q_name = f"rbac-q-{uuid4().hex[:6]}"
    q_res = await client.post("/v1/queues", headers=admin_a, json={"name": q_name})
    assert q_res.status_code == 201

    job_res = await client.post(
        "/v1/jobs",
        headers=dev_a,
        json={"queue": q_name, "payload": {"k": 1}},
    )
    assert job_res.status_code == 201
    job_a_id = str(job_res.json()["id"])

    # Create a dead job for DLQ tests
    dead_job_res = await client.post(
        "/v1/jobs",
        headers=dev_a,
        json={"queue": "dlq-rbac", "payload": {"dead": True}, "max_attempts": 1},
    )
    assert dead_job_res.status_code == 201
    dead_job_id = str(dead_job_res.json()["id"])
    claim_res = await client.post(
        "/v1/jobs:claim",
        headers=dev_a,
        json={
            "worker_id": str(uuid4()),
            "queues": ["dlq-rbac"],
            "max_jobs": 1,
            "lease_seconds": 30,
        },
    )
    assert claim_res.status_code == 200
    attempt_id = str(claim_res.json()["jobs"][0]["current_attempt_id"])
    worker_id = str(claim_res.json()["jobs"][0]["worker_id"])

    # Dead-letter via gRPC Fail
    async with grpc.aio.insecure_channel(grpc_env.addr) as ch:
        stub = dispatcher_pb2_grpc.DispatcherStub(ch)  # type: ignore[no-untyped-call]
        ack = await stub.Fail(
            dispatcher_pb2.FailRequest(
                worker_id=worker_id,
                job_id=dead_job_id,
                attempt_id=attempt_id,
                error="boom",
                retryable=False,
            ),
            metadata=_bearer_meta(dev_a_raw),
        )
        assert ack.accepted is True and ack.status == "dead"

        # gRPC auth truth table: unauth -> UNAUTHENTICATED, viewer -> PERMISSION_DENIED
        with pytest.raises(grpc.aio.AioRpcError) as unauth_err:
            await stub.Register(
                dispatcher_pb2.RegisterRequest(
                    hostname="h", pid=1, queues=[q_name], concurrency=1, sdk_version="0.3.0"
                )
            )
        assert unauth_err.value.code() == grpc.StatusCode.UNAUTHENTICATED

        with pytest.raises(grpc.aio.AioRpcError) as viewer_err:
            await stub.Register(
                dispatcher_pb2.RegisterRequest(
                    hostname="h", pid=1, queues=[q_name], concurrency=1, sdk_version="0.3.0"
                ),
                metadata=_bearer_meta(viewer_a_raw),
            )
        assert viewer_err.value.code() == grpc.StatusCode.PERMISSION_DENIED

        with pytest.raises(grpc.aio.AioRpcError) as claim_viewer_err:
            await stub.Claim(
                dispatcher_pb2.ClaimRequest(
                    worker_id=str(uuid4()), queues=[q_name], max_jobs=1, lease_s=30, wait_ms=0
                ),
                metadata=_bearer_meta(viewer_a_raw),
            )
        assert claim_viewer_err.value.code() == grpc.StatusCode.PERMISSION_DENIED

    wf_res = await client.post(
        "/v1/workflows",
        headers=dev_a,
        json={
            "name": "wf-rbac",
            "steps": [{"key": "a", "queue": q_name, "payload": {"step": "a"}}],
        },
    )
    assert wf_res.status_code == 201
    wf_a_id = str(wf_res.json()["id"])

    cron_res = await client.post(
        "/v1/crons",
        headers=admin_a,
        json={"name": f"cron-a-{uuid4().hex[:6]}", "queue": q_name, "cron_expr": "0 * * * *"},
    )
    assert cron_res.status_code == 201
    cron_a_id = str(cron_res.json()["id"])

    key_a2_id, _, _ = await _create_role_key(client, admin_a, "viewer")

    # HTTP RBAC assertions matching docs/RBAC.md
    RbacRow = tuple[
        str,
        str,
        dict[str, Any] | None,
        tuple[int, ...],
        tuple[int, ...],
        tuple[int, ...],
    ]
    checks: list[RbacRow] = [
        ("GET", "/v1/jobs", None, (200,), (200,), (200,)),
        ("POST", "/v1/jobs", {"queue": q_name, "payload": {"x": 1}}, (403,), (201,), (201,)),
        (
            "POST",
            "/v1/jobs:claim",
            {"worker_id": str(uuid4()), "queues": ["none"], "max_jobs": 1, "lease_seconds": 30},
            (403,),
            (200,),
            (200,),
        ),
        ("GET", f"/v1/jobs/{job_a_id}", None, (200,), (200,), (200,)),
        ("POST", f"/v1/jobs/{job_a_id}:cancel", None, (403,), (200, 409), (200, 409)),
        ("POST", f"/v1/jobs/{job_a_id}:retry", None, (403,), (409,), (409,)),
        ("GET", "/v1/queues", None, (403,), (403,), (200,)),
        ("POST", "/v1/queues", {"name": f"q-rbac-{uuid4().hex[:6]}"}, (403,), (403,), (201,)),
        ("PATCH", f"/v1/queues/{q_name}", {"paused": False}, (403,), (403,), (200,)),
        ("GET", f"/v1/queues/{q_name}/stats", None, (200,), (200,), (200,)),
        ("GET", "/v1/dlq", None, (200,), (200,), (200,)),
        ("GET", f"/v1/dlq/{dead_job_id}", None, (200,), (200,), (200,)),
        ("POST", f"/v1/dlq/{dead_job_id}:discard", None, (403,), (200, 409), (200, 409)),
        ("GET", "/v1/workflows", None, (200,), (200,), (200,)),
        (
            "POST",
            "/v1/workflows",
            {"name": "w", "steps": [{"key": "s1", "queue": q_name, "payload": {}}]},
            (403,),
            (201,),
            (201,),
        ),
        ("GET", f"/v1/workflows/{wf_a_id}", None, (200,), (200,), (200,)),
        ("POST", f"/v1/workflows/{wf_a_id}:cancel", None, (403,), (200, 409), (200, 409)),
        ("GET", "/v1/crons", None, (403,), (403,), (200,)),
        (
            "POST",
            "/v1/crons",
            {"name": f"c-{uuid4().hex[:6]}", "queue": q_name, "cron_expr": "0 * * * *"},
            (403,),
            (403,),
            (201,),
        ),
        ("GET", f"/v1/crons/{cron_a_id}", None, (403,), (403,), (200,)),
        ("PATCH", f"/v1/crons/{cron_a_id}", {"enabled": True}, (403,), (403,), (200,)),
        ("GET", "/v1/workers", None, (200,), (200,), (200,)),
        ("GET", "/v1/api-keys", None, (403,), (403,), (200,)),
        ("POST", "/v1/api-keys", {"role": "viewer"}, (403,), (403,), (201,)),
        ("GET", "/v1/org/usage", None, (200,), (200,), (200,)),
        ("GET", "/v1/org/quotas", None, (200,), (200,), (200,)),
        ("PATCH", "/v1/org/quotas", {"quota_max_queues": 100}, (403,), (403,), (200,)),
        ("GET", "/v1/audit-logs", None, (403,), (403,), (200,)),
    ]

    for method, path, body, viewer_codes, dev_codes, admin_codes in checks:
        unauth_res = await client.request(method, path, json=body)
        assert unauth_res.status_code == 401, (method, path, unauth_res.text)

        v_res = await client.request(method, path, headers=viewer_a, json=body)
        assert v_res.status_code in viewer_codes, (method, path, v_res.status_code, v_res.text)

        d_res = await client.request(method, path, headers=dev_a, json=body)
        assert d_res.status_code in dev_codes, (method, path, d_res.status_code, d_res.text)

        a_res = await client.request(method, path, headers=admin_a, json=body)
        assert a_res.status_code in admin_codes, (method, path, a_res.status_code, a_res.text)

    # DELETE RBAC checks on dedicated resources
    assert (await client.delete(f"/v1/crons/{cron_a_id}")).status_code == 401
    assert (await client.delete(f"/v1/crons/{cron_a_id}", headers=viewer_a)).status_code == 403
    assert (await client.delete(f"/v1/crons/{cron_a_id}", headers=dev_a)).status_code == 403
    assert (await client.delete(f"/v1/api-keys/{key_a2_id}", headers=viewer_a)).status_code == 403
    assert (await client.delete(f"/v1/api-keys/{key_a2_id}", headers=dev_a)).status_code == 403

    # Cross-tenant isolation: Org B Admin receives 404 on Org A resources
    cross_tenant_calls = [
        ("DELETE", f"/v1/api-keys/{key_a2_id}", None),
        ("GET", f"/v1/jobs/{job_a_id}", None),
        ("GET", f"/v1/workflows/{wf_a_id}", None),
        ("GET", f"/v1/crons/{cron_a_id}", None),
        ("PATCH", f"/v1/queues/{q_name}", {"paused": True}),
        ("GET", f"/v1/dlq/{dead_job_id}", None),
    ]
    for method, path, body in cross_tenant_calls:
        ct_res = await client.request(method, path, headers=admin_b, json=body)
        assert ct_res.status_code == 404, (method, path, ct_res.status_code, ct_res.text)

    # Org B lists exclude Org A records
    org_b_keys = await client.get("/v1/api-keys", headers=admin_b)
    assert org_b_keys.status_code == 200
    assert all(UUID(item["org_id"]) != org_a_id for item in org_b_keys.json())

    org_b_audit = await client.get("/v1/audit-logs", headers=admin_b)
    assert org_b_audit.status_code == 200
    assert org_b_audit.json()["items"] == []

    assert (await client.delete(f"/v1/crons/{cron_a_id}", headers=admin_a)).status_code == 204
    assert (await client.delete(f"/v1/api-keys/{key_a2_id}", headers=admin_a)).status_code == 204
    _ = admin_b_raw


async def test_api_key_lifecycle_auth_cache_and_audit_logs(
    local_app_client: tuple[Any, httpx.AsyncClient],
) -> None:
    app, client = local_app_client
    _, admin_raw, admin_hdrs = await _bootstrap_org(client, "audit-org")

    # Reject invalid role
    bad_role = await client.post(
        "/v1/api-keys",
        headers=admin_hdrs,
        json={"role": "bootstrap"},
    )
    assert bad_role.status_code == 400

    # Create developer key
    dev_id, dev_raw, dev_hdrs = await _create_role_key(client, admin_hdrs, "developer")
    listed = await client.get("/v1/api-keys", headers=admin_hdrs)
    assert listed.status_code == 200
    listed_text = listed.text
    assert dev_raw not in listed_text
    assert admin_raw not in listed_text
    assert "key_hash" not in listed_text

    # Auth cache miss then hit
    cache = app.state.auth_cache
    hits_before = cache.hits
    misses_before = cache.misses

    r1 = await client.get("/v1/jobs", headers=dev_hdrs)
    assert r1.status_code == 200
    assert cache.misses == misses_before + 1
    assert cache.hits == hits_before

    r2 = await client.get("/v1/jobs", headers=dev_hdrs)
    assert r2.status_code == 200
    assert cache.hits == hits_before + 1
    assert cache.misses == misses_before + 1

    # Immediate revocation evicts auth cache and invalidates next request
    rev = await client.delete(f"/v1/api-keys/{dev_id}", headers=admin_hdrs)
    assert rev.status_code == 204
    r3 = await client.get("/v1/jobs", headers=dev_hdrs)
    assert r3.status_code == 401

    # Exercise remaining audited mutations (using admin_hdrs + secret payload sentinel)
    secret_payload_marker = "top-secret-payload-value-never-in-audit"
    q_name = f"audit-q-{uuid4().hex[:6]}"
    q_create = await client.post("/v1/queues", headers=admin_hdrs, json={"name": q_name})
    assert q_create.status_code == 201
    q_patch = await client.patch(
        f"/v1/queues/{q_name}",
        headers=admin_hdrs,
        json={"paused": False},
    )
    assert q_patch.status_code == 200

    j = await client.post(
        "/v1/jobs",
        headers=admin_hdrs,
        json={"queue": q_name, "payload": {"secret_field": secret_payload_marker}},
    )
    assert j.status_code == 201
    j_cancel = await client.post(f"/v1/jobs/{j.json()['id']}:cancel", headers=admin_hdrs)
    assert j_cancel.status_code == 200

    c = await client.post(
        "/v1/crons",
        headers=admin_hdrs,
        json={"name": f"c-{uuid4().hex[:6]}", "queue": q_name, "cron_expr": "0 * * * *"},
    )
    assert c.status_code == 201
    cron_id = c.json()["id"]
    c_patch = await client.patch(
        f"/v1/crons/{cron_id}",
        headers=admin_hdrs,
        json={"enabled": False},
    )
    assert c_patch.status_code == 200
    assert (await client.delete(f"/v1/crons/{cron_id}", headers=admin_hdrs)).status_code == 204

    w = await client.post(
        "/v1/workflows",
        headers=admin_hdrs,
        json={
            "name": "wf-audit",
            "steps": [
                {
                    "key": "s1",
                    "queue": q_name,
                    "payload": {"secret_field": secret_payload_marker},
                }
            ],
        },
    )
    assert w.status_code == 201
    wf_id = w.json()["id"]
    w_cancel = await client.post(f"/v1/workflows/{wf_id}:cancel", headers=admin_hdrs)
    assert w_cancel.status_code == 200
    assert (
        await client.patch("/v1/org/quotas", headers=admin_hdrs, json={"quota_max_crons": 50})
    ).status_code == 200

    # Paginate all audit logs via cursor
    all_items: list[dict[str, Any]] = []
    cursor: str | None = None
    while True:
        params: dict[str, Any] = {"limit": 4}
        if cursor is not None:
            params["cursor"] = cursor
        page = await client.get("/v1/audit-logs", headers=admin_hdrs, params=params)
        assert page.status_code == 200
        body = page.json()
        all_items.extend(body["items"])
        cursor = body["next_cursor"]
        if cursor is None:
            break

    actions = {item["action"] for item in all_items}
    expected_actions = {
        "api_key.created",
        "api_key.revoked",
        "queue.created",
        "queue.updated",
        "job.enqueued",
        "job.cancelled",
        "cron.created",
        "cron.updated",
        "cron.deleted",
        "workflow.submitted",
        "workflow.cancelled",
        "org.quota_updated",
    }
    assert expected_actions <= actions

    serialized_audit = str(all_items)
    assert dev_raw not in serialized_audit
    assert admin_raw not in serialized_audit
    assert "argon2id" not in serialized_audit
    assert secret_payload_marker not in serialized_audit

    # Filtered audit query
    filtered = await client.get(
        "/v1/audit-logs",
        headers=admin_hdrs,
        params={"action": "api_key.created"},
    )
    assert filtered.status_code == 200
    assert len(filtered.json()["items"]) == 1
    assert filtered.json()["items"][0]["action"] == "api_key.created"


async def test_quotas_idempotent_replay_and_usage_daily(
    client: httpx.AsyncClient,
    grpc_env: GrpcEnv,
) -> None:
    org_id, admin_raw, admin_hdrs = await _bootstrap_org(client, "quota-org")

    q_res = await client.patch(
        "/v1/org/quotas",
        headers=admin_hdrs,
        json={
            "quota_max_daily_jobs": 2,
            "quota_max_active_jobs": 2,
            "quota_max_queues": 1,
            "quota_max_crons": 1,
        },
    )
    assert q_res.status_code == 200

    # Daily & active job quotas + idempotent replay exemption at boundary
    j1 = await client.post(
        "/v1/jobs",
        headers=admin_hdrs,
        json={"queue": "q1", "payload": {"n": 1}, "idempotency_key": "k1"},
    )
    assert j1.status_code == 201
    j2 = await client.post(
        "/v1/jobs",
        headers=admin_hdrs,
        json={"queue": "q1", "payload": {"n": 2}, "idempotency_key": "k2"},
    )
    assert j2.status_code == 201

    j3 = await client.post(
        "/v1/jobs",
        headers=admin_hdrs,
        json={"queue": "q1", "payload": {"n": 3}},
    )
    assert j3.status_code == 429
    assert j3.json()["type"] == "https://kiln.dev/problems/quota-exceeded"

    # Replaying k1 at quota limit succeeds cleanly as 200 replay
    replay_k1 = await client.post(
        "/v1/jobs",
        headers=admin_hdrs,
        json={"queue": "q1", "payload": {"n": 1}, "idempotency_key": "k1"},
    )
    assert replay_k1.status_code == 200
    assert replay_k1.headers.get("Kiln-Idempotent-Replay") == "true"

    # Workflow exceeding quota fails 429 with zero orphan rows
    wf_fail = await client.post(
        "/v1/workflows",
        headers=admin_hdrs,
        json={
            "name": "wf-over-quota",
            "steps": [
                {"key": "a", "queue": "q1", "payload": {}},
                {"key": "b", "queue": "q1", "payload": {}, "depends_on": ["a"]},
            ],
        },
    )
    assert wf_fail.status_code == 429
    assert (await client.get("/v1/workflows", headers=admin_hdrs)).json()["items"] == []

    # Queue and cron quotas
    q1_res = await client.post("/v1/queues", headers=admin_hdrs, json={"name": "q1"})
    assert q1_res.status_code == 201
    q2_res = await client.post("/v1/queues", headers=admin_hdrs, json={"name": "q2"})
    assert q2_res.status_code == 429

    c1 = await client.post(
        "/v1/crons",
        headers=admin_hdrs,
        json={"name": "c1", "queue": "q1", "cron_expr": "0 * * * *"},
    )
    assert c1.status_code == 201
    c2 = await client.post(
        "/v1/crons",
        headers=admin_hdrs,
        json={"name": "c2", "queue": "q1", "cron_expr": "0 * * * *"},
    )
    assert c2.status_code == 429

    # Cancel j2 (usage_daily.jobs_cancelled), raise quotas, enqueue j4, complete j1 & dead-letter j4
    j2_cancel = await client.post(f"/v1/jobs/{j2.json()['id']}:cancel", headers=admin_hdrs)
    assert j2_cancel.status_code == 200
    assert (
        await client.patch(
            "/v1/org/quotas",
            headers=admin_hdrs,
            json={"quota_max_daily_jobs": 10, "quota_max_active_jobs": 10},
        )
    ).status_code == 200

    j4 = await client.post(
        "/v1/jobs",
        headers=admin_hdrs,
        json={"queue": "q1", "payload": {"n": 4}, "max_attempts": 1},
    )
    assert j4.status_code == 201

    worker_id = str(uuid4())
    async with grpc.aio.insecure_channel(grpc_env.addr) as ch:
        stub = dispatcher_pb2_grpc.DispatcherStub(ch)  # type: ignore[no-untyped-call]
        claimed = await stub.Claim(
            dispatcher_pb2.ClaimRequest(
                worker_id=worker_id, queues=["q1"], max_jobs=10, lease_s=30, wait_ms=0
            ),
            metadata=_bearer_meta(admin_raw),
        )
        assert len(claimed.jobs) == 2
        by_id = {c.job_id: c for c in claimed.jobs}
        c1_pb = by_id[str(j1.json()["id"])]
        c4_pb = by_id[str(j4.json()["id"])]

        ack_ok = await stub.Complete(
            dispatcher_pb2.CompleteRequest(
                worker_id=worker_id,
                job_id=c1_pb.job_id,
                attempt_id=c1_pb.attempt_id,
                result_json=b'{"done":true}',
            ),
            metadata=_bearer_meta(admin_raw),
        )
        assert ack_ok.accepted is True

        ack_dead = await stub.Fail(
            dispatcher_pb2.FailRequest(
                worker_id=worker_id,
                job_id=c4_pb.job_id,
                attempt_id=c4_pb.attempt_id,
                error="fatal",
                retryable=False,
            ),
            metadata=_bearer_meta(admin_raw),
        )
        assert ack_dead.accepted is True and ack_dead.status == "dead"

    usage = await client.get("/v1/org/usage", headers=admin_hdrs)
    assert usage.status_code == 200
    u = usage.json()
    assert u["today"]["jobs_enqueued"] == 3
    assert u["today"]["jobs_cancelled"] == 1
    assert u["today"]["jobs_succeeded"] == 1
    assert u["today"]["jobs_failed"] == 1
    assert u["today"]["jobs_dead"] == 1
    assert u["today"]["api_requests"] >= 1
    assert u["current_active_jobs"] == 0
    assert u["current_queues"] == 1
    assert u["current_crons"] == 1
    _ = org_id


async def test_redis_lua_rate_limit_atomic_burst_and_refill(
    postgres_url: str,
    redis_url: str,
) -> None:
    settings = Settings(
        database_url=postgres_url,
        redis_url=redis_url,
        bootstrap_token="test-bootstrap-token",
        db_pool_min=1,
        db_pool_max=12,
        rate_limit_enabled=True,
        rate_limit_local_fallback=False,
    )
    app = create_app(settings)
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://testserver",
        ) as async_client,
    ):
        _, _, admin_hdrs = await _bootstrap_org(async_client, "rl-redis")
        _, _, dev_hdrs = await _create_role_key(async_client, admin_hdrs, "developer")
        patch_res = await async_client.patch(
            "/v1/org/quotas",
            headers=admin_hdrs,
            json={"rate_limit_rps": 2.0, "rate_limit_burst": 3},
        )
        assert patch_res.status_code == 200

        # Let bucket refill completely to burst=3 before firing concurrent burst
        await asyncio.sleep(1.6)

        responses = await asyncio.gather(
            *(async_client.get("/v1/jobs", headers=dev_hdrs) for _ in range(5))
        )
        ok_res = [r for r in responses if r.status_code == 200]
        limited_res = [r for r in responses if r.status_code == 429]
        assert len(ok_res) == 3, [r.status_code for r in responses]
        assert len(limited_res) == 2

        for r in ok_res:
            assert r.headers.get("X-RateLimit-Limit") == "3"
            assert "X-RateLimit-Remaining" in r.headers
        for r in limited_res:
            assert int(r.headers["Retry-After"]) >= 1
            assert r.json()["type"] == "https://kiln.dev/problems/rate-limit-exceeded"

        # Wait ~0.6s for 1 token refill at 2 RPS
        await asyncio.sleep(0.6)
        refill_res = await async_client.get("/v1/jobs", headers=dev_hdrs)
        assert refill_res.status_code == 200

        await asyncio.sleep(0.6)
        usage_res = await async_client.get("/v1/org/usage", headers=admin_hdrs)
        assert usage_res.status_code == 200
        assert usage_res.json()["today"]["rate_limited_requests"] >= 2


async def test_metrics_low_cardinality_and_otel_trace_propagation(
    postgres_url: str,
    local_app_client: tuple[Any, httpx.AsyncClient],
) -> None:
    _, client = local_app_client
    _, _, admin_hdrs = await _bootstrap_org(client, "obs-org")
    await client.patch(
        "/v1/org/quotas",
        headers=admin_hdrs,
        json={"quota_max_daily_jobs": 1},
    )

    exporter = InMemorySpanExporter()
    provider = init_tracing(service_name="kiln-test-otel", enabled=False, exporter=exporter)
    assert provider is not None
    tracer = get_tracer("kiln.test.otel", provider=provider)
    try:
        with tracer.start_as_current_span("test.parent") as parent_span:
            parent_ctx = parent_span.get_span_context()
            traced_headers = {**admin_hdrs, **inject_trace_meta()}
            j_res = await client.post(
                "/v1/jobs",
                headers=traced_headers,
                json={"queue": "obs-q", "payload": {"trace": True}},
            )
            assert j_res.status_code == 201
            job_id = str(j_res.json()["id"])

        # Trigger 429 quota_exceeded counter and normalized GET /v1/jobs/{job_id} route label
        over_res = await client.post(
            "/v1/jobs",
            headers=admin_hdrs,
            json={"queue": "obs-q", "payload": {"trace": False}},
        )
        assert over_res.status_code == 429
        get_res = await client.get(f"/v1/jobs/{job_id}", headers=admin_hdrs)
        assert get_res.status_code == 200

        metrics_res = await client.get("/metrics")
        assert metrics_res.status_code == 200
        metrics_text = metrics_res.text
        assert 'route="/v1/jobs/{job_id}"' in metrics_text
        assert job_id not in metrics_text
        assert "kiln_auth_cache_total" in metrics_text
        assert "kiln_quota_exceeded_total" in metrics_text
        assert "kiln_ratelimit_decisions_total" in metrics_text
        assert "kiln_event_loop_lag_seconds" in metrics_text

        # Verify traceparent persisted in PostgreSQL jobs.payload_meta and links child span
        pool = await create_pool(Settings(database_url=postgres_url, db_pool_min=1, db_pool_max=2))
        try:
            async with pool.acquire() as conn:
                payload_meta = await conn.fetchval(
                    "SELECT payload_meta FROM jobs WHERE id = $1",
                    UUID(job_id),
                )
        finally:
            await pool.close()

        assert isinstance(payload_meta, dict)
        assert "traceparent" in payload_meta
        extracted = extract_trace_context(payload_meta)
        assert extracted is not None

        with tracer.start_as_current_span("kiln.job.execute", context=extracted):
            pass

        provider.force_flush(timeout_millis=2000)
        spans = exporter.get_finished_spans()
        by_name = {s.name: s for s in spans}
        assert "test.parent" in by_name
        assert "kiln.job.execute" in by_name
        child = by_name["kiln.job.execute"]
        assert child.context is not None
        assert child.context.trace_id == parent_ctx.trace_id
        assert child.parent is not None
        expected_parent_span_id = int(payload_meta["traceparent"].split("-")[2], 16)
        assert child.parent.span_id == expected_parent_span_id
        assert re.fullmatch(
            r"00-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}",
            payload_meta["traceparent"],
        )
    finally:
        shutdown_tracing(provider)
