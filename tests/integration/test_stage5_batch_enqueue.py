import asyncio
from typing import Any
from uuid import UUID, uuid4

import httpx
from kiln_sdk import Client

from kiln.api.app import create_app
from kiln.config import Settings
from kiln.queue.wakeup import WakeupBus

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


class _SpyWakeupBus(WakeupBus):
    def __init__(self, redis_url: str) -> None:
        super().__init__(redis_url, poll_interval_s=0.1)
        self.published: list[tuple[UUID, str]] = []

    async def publish(self, org_id: UUID, queue: str) -> None:
        self.published.append((org_id, queue))

    async def close(self) -> None:
        return None


async def test_batch_enqueue_mixed_replay_duplicate_and_concurrent(
    client: httpx.AsyncClient,
) -> None:
    _, _, hdrs = await _bootstrap_org(client, "batch-mix")

    pre = await client.post(
        "/v1/jobs",
        headers=hdrs,
        json={"queue": "q_pre", "payload": {"pre": True}, "idempotency_key": "pre-key"},
    )
    assert pre.status_code == 201
    pre_id = str(pre.json()["id"])

    # 5 items: [pre-existing, dup-new-1, new-a, dup-new-1 (in-batch dup), new-b]
    batch_body = {
        "jobs": [
            {"queue": "q_pre", "payload": {"pre": True}, "idempotency_key": "pre-key"},
            {"queue": "q_one", "payload": {"marker": "dup"}, "idempotency_key": "dup-key"},
            {"queue": "q_two", "payload": {"marker": "a"}},
            {"queue": "q_one", "payload": {"marker": "dup"}, "idempotency_key": "dup-key"},
            {"queue": "q_two", "payload": {"marker": "b"}, "idempotency_key": "unique-b"},
        ]
    }
    res = await client.post("/v1/jobs:batch", headers=hdrs, json=batch_body)
    assert res.status_code == 201, res.text
    data = res.json()
    assert data["enqueued_count"] == 3
    assert data["replayed_count"] == 2
    items = data["items"]
    assert len(items) == 5

    # Exact input ordering + idempotent dedupe flags
    assert items[0]["job"]["id"] == pre_id and items[0]["replayed"] is True
    assert items[1]["replayed"] is False
    assert items[2]["job"]["payload"] == {"marker": "a"} and items[2]["replayed"] is False
    assert items[3]["job"]["id"] == items[1]["job"]["id"] and items[3]["replayed"] is True
    assert items[4]["job"]["payload"] == {"marker": "b"} and items[4]["replayed"] is False

    # Pure replay batch returns 200 and enqueued_count == 0
    replay_res = await client.post(
        "/v1/jobs:batch",
        headers=hdrs,
        json={
            "jobs": [
                {"queue": "q_pre", "payload": {"pre": True}, "idempotency_key": "pre-key"},
                {"queue": "q_one", "payload": {"marker": "dup"}, "idempotency_key": "dup-key"},
                {"queue": "q_two", "payload": {"marker": "b"}, "idempotency_key": "unique-b"},
            ]
        },
    )
    assert replay_res.status_code == 200, replay_res.text
    rdata = replay_res.json()
    assert rdata["enqueued_count"] == 0
    assert rdata["replayed_count"] == 3

    # Check single summary audit log (no job payloads!) + usage_daily.jobs_enqueued == 1 + 3 = 4
    audits = await client.get(
        "/v1/audit-logs",
        headers=hdrs,
        params={"action": "job.batch_enqueued"},
    )
    assert audits.status_code == 200
    audit_items = audits.json()["items"]
    assert len(audit_items) == 2
    assert all(a["resource_type"] == "job_batch" and a["resource_id"] is None for a in audit_items)
    assert "marker" not in str(audit_items)

    usage = await client.get("/v1/org/usage", headers=hdrs)
    assert usage.status_code == 200
    assert usage.json()["today"]["jobs_enqueued"] == 4

    # Concurrent overlapping batches sharing new keys
    overlap_payload = {
        "jobs": [
            {"queue": "q_conc", "payload": {"i": 1}, "idempotency_key": "conc-k1"},
            {"queue": "q_conc", "payload": {"i": 2}, "idempotency_key": "conc-k2"},
        ]
    }
    c1, c2 = await asyncio.gather(
        client.post("/v1/jobs:batch", headers=hdrs, json=overlap_payload),
        client.post("/v1/jobs:batch", headers=hdrs, json=overlap_payload),
    )
    assert c1.status_code in (200, 201)
    assert c2.status_code in (200, 201)
    d1, d2 = c1.json(), c2.json()
    assert d1["enqueued_count"] + d2["enqueued_count"] == 2
    assert d1["replayed_count"] + d2["replayed_count"] == 2
    assert d1["items"][0]["job"]["id"] == d2["items"][0]["job"]["id"]
    assert d1["items"][1]["job"]["id"] == d2["items"][1]["job"]["id"]


async def test_batch_enqueue_quotas_rbac_limits_and_client(
    postgres_url: str,
    client: httpx.AsyncClient,
) -> None:
    _, admin_raw, admin_hdrs = await _bootstrap_org(client, "batch-rbac")
    viewer_res = await client.post("/v1/api-keys", headers=admin_hdrs, json={"role": "viewer"})
    assert viewer_res.status_code == 201
    viewer_hdrs = {"Authorization": f"Bearer {viewer_res.json()['api_key']}"}

    sample = {"jobs": [{"queue": "q1", "payload": {"x": 1}}]}
    assert (await client.post("/v1/jobs:batch", json=sample)).status_code == 401
    viewer_batch = await client.post("/v1/jobs:batch", headers=viewer_hdrs, json=sample)
    assert viewer_batch.status_code == 403

    # Empty batch and >500 batch rejected
    empty_res = await client.post("/v1/jobs:batch", headers=admin_hdrs, json={"jobs": []})
    assert empty_res.status_code == 422
    too_many = {"jobs": [{"queue": "q1", "payload": {}} for _ in range(501)]}
    too_many_res = await client.post("/v1/jobs:batch", headers=admin_hdrs, json=too_many)
    assert too_many_res.status_code == 422

    # Oversized per-job payload (>256 KB) -> 413
    oversized = {"jobs": [{"queue": "q1", "payload": {"blob": "x" * 270_000}}]}
    res_413 = await client.post("/v1/jobs:batch", headers=admin_hdrs, json=oversized)
    assert res_413.status_code == 413
    assert res_413.headers["content-type"].startswith("application/problem+json")

    # Quota boundary + replay exemption
    assert (
        await client.patch(
            "/v1/org/quotas",
            headers=admin_hdrs,
            json={"quota_max_daily_jobs": 3, "quota_max_active_jobs": 3},
        )
    ).status_code == 200

    seed_2 = await client.post(
        "/v1/jobs:batch",
        headers=admin_hdrs,
        json={
            "jobs": [
                {"queue": "q1", "payload": {"n": 1}, "idempotency_key": "qb-1"},
                {"queue": "q1", "payload": {"n": 2}, "idempotency_key": "qb-2"},
            ]
        },
    )
    assert seed_2.status_code == 201

    # Batch of 2 new jobs exceeds quota 3 -> 429 with ZERO partial inserts
    over_quota = await client.post(
        "/v1/jobs:batch",
        headers=admin_hdrs,
        json={
            "jobs": [
                {"queue": "q1", "payload": {"n": 3}, "idempotency_key": "qb-fail-1"},
                {"queue": "q1", "payload": {"n": 4}, "idempotency_key": "qb-fail-2"},
            ]
        },
    )
    assert over_quota.status_code == 429
    assert over_quota.json()["type"] == "https://kiln.dev/problems/quota-exceeded"
    listed = (await client.get("/v1/jobs", headers=admin_hdrs)).json()["items"]
    assert len(listed) == 2

    # Batch containing only replays succeeds (200) even when daily count is near/at limit
    # First consume the 3rd slot cleanly
    slot_3 = await client.post(
        "/v1/jobs",
        headers=admin_hdrs,
        json={"queue": "q1", "payload": {"n": 3}, "idempotency_key": "qb-3"},
    )
    assert slot_3.status_code == 201
    replay_at_limit = await client.post(
        "/v1/jobs:batch",
        headers=admin_hdrs,
        json={
            "jobs": [
                {"queue": "q1", "payload": {"n": 1}, "idempotency_key": "qb-1"},
                {"queue": "q1", "payload": {"n": 2}, "idempotency_key": "qb-2"},
            ]
        },
    )
    assert replay_at_limit.status_code == 200
    assert replay_at_limit.json()["enqueued_count"] == 0
    assert replay_at_limit.json()["replayed_count"] == 2

    # Client.enqueue_batch() smoke test via ASGITransport
    settings = Settings(
        database_url=postgres_url,
        bootstrap_token="test-bootstrap-token",
        db_pool_min=1,
        db_pool_max=4,
    )
    app = create_app(settings)
    async with app.router.lifespan_context(app):
        sdk_transport = httpx.ASGITransport(app=app)
        async with Client(
            "http://testserver",
            admin_raw,
            transport=sdk_transport,
        ) as sdk_client:
            sdk_res = await sdk_client.enqueue_batch(
                [{"queue": "q1", "payload": {"n": 1}, "idempotency_key": "qb-1"}]
            )
            assert sdk_res["replayed_count"] == 1
            assert sdk_res["enqueued_count"] == 0


async def test_batch_enqueue_deduplicates_wakeups(postgres_url: str) -> None:
    settings = Settings(
        database_url=postgres_url,
        redis_url="redis://127.0.0.1:6399/0",
        bootstrap_token="test-bootstrap-token",
        db_pool_min=1,
        db_pool_max=6,
    )
    app = create_app(settings)
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://testserver",
        ) as client,
    ):
        spy = _SpyWakeupBus("redis://127.0.0.1:6399/0")
        app.state.wakeup = spy

        org_id, _, hdrs = await _bootstrap_org(client, "batch-wake")
        jobs_payload: list[dict[str, Any]] = [
            {"queue": "q_a" if i % 2 == 0 else "q_b", "payload": {"idx": i}}
            for i in range(50)
        ]
        res = await client.post("/v1/jobs:batch", headers=hdrs, json={"jobs": jobs_payload})
        assert res.status_code == 201, res.text
        assert res.json()["enqueued_count"] == 50
        assert spy.published == [(org_id, "q_a"), (org_id, "q_b")]
