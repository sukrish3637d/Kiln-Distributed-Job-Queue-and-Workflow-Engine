import asyncio
from typing import Any
from uuid import uuid4

import httpx

_BOOTSTRAP_HEADERS = {"X-Bootstrap-Token": "test-bootstrap-token"}


async def _create_org_and_headers(client: httpx.AsyncClient, name: str) -> dict[str, str]:
    response = await client.post(
        "/v1/orgs",
        headers=_BOOTSTRAP_HEADERS,
        json={"name": name, "plan": "pro"},
    )
    assert response.status_code == 201, response.text
    api_key = response.json()["api_key"]
    return {"Authorization": f"Bearer {api_key}"}


async def test_stage0_jobs_end_to_end_flow(client: httpx.AsyncClient) -> None:
    health_resp = await client.get("/healthz")
    assert health_resp.status_code == 200
    assert health_resp.json() == {"status": "ok"}

    ready_resp = await client.get("/readyz")
    assert ready_resp.status_code == 200
    assert ready_resp.json() == {"status": "ready"}

    auth_headers = await _create_org_and_headers(client, f"acme-{uuid4().hex[:8]}")

    low_payload: dict[str, Any] = {"to": "low@example.com", "template": "digest"}
    high_payload: dict[str, Any] = {"to": "high@example.com", "template": "reset-password"}

    enqueue_low = await client.post(
        "/v1/jobs",
        headers=auth_headers,
        json={"queue": "emails", "priority": 2, "payload": low_payload},
    )
    assert enqueue_low.status_code == 201, enqueue_low.text
    low_job = enqueue_low.json()

    enqueue_high = await client.post(
        "/v1/jobs",
        headers=auth_headers,
        json={"queue": "emails", "priority": 9, "payload": high_payload},
    )
    assert enqueue_high.status_code == 201, enqueue_high.text
    high_job = enqueue_high.json()

    get_resp = await client.get(f"/v1/jobs/{high_job['id']}", headers=auth_headers)
    assert get_resp.status_code == 200, get_resp.text
    fetched = get_resp.json()
    assert fetched["id"] == high_job["id"]
    assert fetched["status"] == "pending"
    assert fetched["payload"] == high_payload

    worker_ids = [str(uuid4()) for _ in range(5)]
    claim_responses = await asyncio.gather(
        *(
            client.post(
                "/v1/jobs:claim",
                headers=auth_headers,
                json={"queues": ["emails"], "worker_id": worker_id, "max_jobs": 1},
            )
            for worker_id in worker_ids
        )
    )

    claimed_jobs: list[dict[str, Any]] = []
    for resp in claim_responses:
        assert resp.status_code == 200, resp.text
        claimed_jobs.extend(resp.json()["jobs"])

    assert len(claimed_jobs) == 2
    claimed_ids = {job["id"] for job in claimed_jobs}
    assert claimed_ids == {low_job["id"], high_job["id"]}

    attempt_ids = {job["current_attempt_id"] for job in claimed_jobs}
    assert len(attempt_ids) == 2

    for job in claimed_jobs:
        assert job["status"] == "running"
        assert job["attempts"] == 1
        assert job["current_attempt_id"] is not None
        assert job["lease_expires_at"] is not None


async def test_enqueue_job_rejects_oversized_payload(client: httpx.AsyncClient) -> None:
    auth_headers = await _create_org_and_headers(client, f"oversized-{uuid4().hex[:8]}")

    oversized_payload = {"blob": "x" * 262150}
    resp = await client.post(
        "/v1/jobs",
        headers=auth_headers,
        json={"queue": "emails", "payload": oversized_payload},
    )

    assert resp.status_code == 413
    assert resp.headers["content-type"].startswith("application/problem+json")
    body = resp.json()
    assert body["status"] == 413
