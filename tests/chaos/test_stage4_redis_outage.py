import asyncio
import re
from uuid import UUID, uuid4

import grpc
import httpx
from prometheus_client import REGISTRY, generate_latest

from kiln.api.app import create_app
from kiln.config import Settings
from kiln.dispatch.server import bind_grpc_server
from kiln.queue.wakeup import WakeupBus
from kiln.store.pool import create_pool
from kiln.v1 import dispatcher_pb2, dispatcher_pb2_grpc


def _counter_value(metric_name: str) -> float:
    text = generate_latest(REGISTRY).decode("utf-8")
    match = re.search(rf"^{re.escape(metric_name)}\s+([0-9.eE+-]+)$", text, re.M)
    return float(match.group(1)) if match else 0.0


async def test_redis_outage_degrades_gracefully_for_ratelimit_and_wakeup(
    postgres_url: str,
) -> None:
    dead_redis_url = "redis://127.0.0.1:6399/0"
    settings = Settings(
        database_url=postgres_url,
        redis_url=dead_redis_url,
        bootstrap_token="test-bootstrap-token",
        db_pool_min=1,
        db_pool_max=8,
        claim_poll_interval_s=0.1,
        rate_limit_enabled=True,
        rate_limit_local_fallback=True,
    )
    app = create_app(settings)
    pool = await create_pool(settings)
    wakeup = WakeupBus(dead_redis_url, poll_interval_s=settings.claim_poll_interval_s)
    grpc_server, grpc_port = bind_grpc_server(pool, wakeup, settings, host="127.0.0.1", port=0)
    await grpc_server.start()

    try:
        async with (
            app.router.lifespan_context(app),
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app),
                base_url="http://testserver",
            ) as client,
        ):
            org_res = await client.post(
                "/v1/orgs",
                headers={"X-Bootstrap-Token": "test-bootstrap-token"},
                json={"name": f"redis-outage-{uuid4().hex[:8]}", "plan": "pro"},
            )
            assert org_res.status_code == 201
            api_key = str(org_res.json()["api_key"])
            hdrs = {"Authorization": f"Bearer {api_key}"}

            quota_res = await client.patch(
                "/v1/org/quotas",
                headers=hdrs,
                json={"rate_limit_rps": 1.0, "rate_limit_burst": 3},
            )
            assert quota_res.status_code == 200

            rl_degraded_before = _counter_value("kiln_ratelimit_degraded_total")
            wakeup_degraded_before = _counter_value("kiln_wakeup_degraded_total")

            # Enqueue succeeds despite Redis publish failure
            enq_res = await client.post(
                "/v1/jobs",
                headers=hdrs,
                json={"queue": "outage-q", "payload": {"ok": True}},
            )
            assert enq_res.status_code == 201
            job_id = str(enq_res.json()["id"])

            # Claim via gRPC long-poll fallback + Complete
            worker_id = str(uuid4())
            meta = (("authorization", f"Bearer {api_key}"),)
            async with grpc.aio.insecure_channel(f"127.0.0.1:{grpc_port}") as ch:
                stub = dispatcher_pb2_grpc.DispatcherStub(ch)  # type: ignore[no-untyped-call]
                # Exercise polling fallback first against an empty queue, then real queue
                empty_claim = await stub.Claim(
                    dispatcher_pb2.ClaimRequest(
                        worker_id=worker_id,
                        queues=["empty-outage-q"],
                        max_jobs=1,
                        lease_s=30,
                        wait_ms=150,
                    ),
                    metadata=meta,
                )
                assert len(empty_claim.jobs) == 0

                claimed = await stub.Claim(
                    dispatcher_pb2.ClaimRequest(
                        worker_id=worker_id,
                        queues=["outage-q"],
                        max_jobs=1,
                        lease_s=30,
                        wait_ms=300,
                    ),
                    metadata=meta,
                )
                assert len(claimed.jobs) == 1
                pb_job = claimed.jobs[0]
                assert pb_job.job_id == job_id

                ack = await stub.Complete(
                    dispatcher_pb2.CompleteRequest(
                        worker_id=worker_id,
                        job_id=pb_job.job_id,
                        attempt_id=pb_job.attempt_id,
                        result_json=b'{"recovered":true}',
                    ),
                    metadata=meta,
                )
                assert ack.accepted is True and ack.status == "succeeded"

            async with pool.acquire() as conn:
                status = await conn.fetchval("SELECT status FROM jobs WHERE id = $1", UUID(job_id))
            assert status == "succeeded"

            # Concurrent burst past local_fallback burst=3 triggers clean 429 (no 500s)
            burst_responses = await asyncio.gather(
                *(client.get("/v1/jobs", headers=hdrs) for _ in range(6))
            )
            statuses = [r.status_code for r in burst_responses]
            assert all(code in (200, 429) for code in statuses), statuses
            assert 429 in statuses

            rl_degraded_after = _counter_value("kiln_ratelimit_degraded_total")
            wakeup_degraded_after = _counter_value("kiln_wakeup_degraded_total")
            assert rl_degraded_after > rl_degraded_before
            assert wakeup_degraded_after > wakeup_degraded_before
    finally:
        await grpc_server.stop(grace=1.0)
        await wakeup.close()
        await pool.close()
