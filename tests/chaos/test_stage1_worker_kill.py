import asyncio
import contextlib
import os
import sys
import time
from pathlib import Path
from uuid import UUID, uuid4

from kiln_sdk import ClaimedJob, JobContext, Worker

from kiln.config import Settings
from kiln.queue.state import JobStatus
from kiln.scheduler.runner import SchedulerRunner
from kiln.store.repo_jobs import JobRepository
from kiln.store.repo_orgs import OrgRepository
from tests.conftest import GrpcEnv

_REPO_ROOT = Path(__file__).resolve().parents[2]
_SDK_DIR = _REPO_ROOT / "sdk"

_SUBPROCESS_WORKER_CODE = """
import asyncio
import os
from kiln_sdk import ClaimedJob, JobContext, Worker

async def main() -> None:
    worker = Worker(
        addr=os.environ["KILN_TEST_ADDR"],
        api_key=os.environ["KILN_TEST_API_KEY"],
        queues=["chaos"],
        concurrency=1,
        lease_s=5,
        heartbeat_interval_s=2.0,
        wait_ms=200,
    )

    @worker.handle("chaos")
    async def handle_chaos(ctx: JobContext, job: ClaimedJob) -> None:
        print(f"STARTED {ctx.attempt_id}", flush=True)
        await asyncio.sleep(60)

    await worker.run()

asyncio.run(main())
"""


async def test_hard_killed_worker_recovers_naturally_via_lease_expiry(
    grpc_env: GrpcEnv,
) -> None:
    org_repo = OrgRepository(grpc_env.pool)
    org, api_key = await org_repo.create_org_with_admin_key(
        name=f"chaos-{uuid4().hex[:8]}",
        plan="pro",
    )
    job_repo = JobRepository(grpc_env.pool)
    job = await job_repo.enqueue_job(
        org_id=org.id,
        queue="chaos",
        payload={"scenario": "sigkill"},
        max_attempts=3,
    )

    scheduler_settings = Settings(
        database_url=grpc_env.postgres_url,
        reaper_interval_s=0.5,
        promote_interval_s=0.5,
        reaper_batch_size=100,
        promote_batch_size=100,
    )
    scheduler_stop = asyncio.Event()
    scheduler = SchedulerRunner(
        pool=grpc_env.pool,
        wakeup=None,
        settings=scheduler_settings,
    )
    scheduler_task = asyncio.create_task(scheduler.run(scheduler_stop))

    env = os.environ.copy()
    existing_pythonpath = env.get("PYTHONPATH", "")
    path_parts = [str(_REPO_ROOT), str(_SDK_DIR)]
    if existing_pythonpath:
        path_parts.append(existing_pythonpath)
    env["PYTHONPATH"] = os.pathsep.join(path_parts)
    env["PYTHONUNBUFFERED"] = "1"
    env["KILN_TEST_ADDR"] = grpc_env.addr
    env["KILN_TEST_API_KEY"] = api_key

    proc = await asyncio.create_subprocess_exec(
        sys.executable,
        "-c",
        _SUBPROCESS_WORKER_CODE,
        env=env,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )

    recovery_stop = asyncio.Event()
    recovery_task: asyncio.Task[None] | None = None
    attempt_1_id: UUID | None = None

    try:
        assert proc.stdout is not None
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline:
            remaining = deadline - time.monotonic()
            line_bytes = await asyncio.wait_for(proc.stdout.readline(), timeout=remaining)
            if not line_bytes:
                stderr_text = ""
                if proc.stderr is not None:
                    stderr_text = (await proc.stderr.read()).decode("utf-8", errors="replace")
                raise AssertionError(
                    f"Worker subprocess exited before starting job. stderr={stderr_text}"
                )
            line = line_bytes.decode("utf-8", errors="replace").strip()
            if line.startswith("STARTED "):
                attempt_1_id = UUID(line.split(" ", 1)[1])
                break

        assert attempt_1_id is not None

        # Hard-kill with zero graceful shutdown (SIGKILL on Linux, TerminateProcess on Windows).
        proc.kill()
        await asyncio.wait_for(proc.wait(), timeout=5.0)

        recovery_worker = Worker(
            addr=grpc_env.addr,
            api_key=api_key,
            queues=["chaos"],
            concurrency=1,
            lease_s=5,
            heartbeat_interval_s=1.0,
            wait_ms=200,
            drain_timeout_s=5.0,
        )

        @recovery_worker.handle("chaos")
        async def handle_recovery(ctx: JobContext, claimed: ClaimedJob) -> dict[str, bool]:
            return {"recovered": True}

        recovery_task = asyncio.create_task(recovery_worker.run(stop_event=recovery_stop))

        # Wait naturally for the 5s lease to expire, reap, promote, and complete (<15s total).
        wait_deadline = time.monotonic() + 15.0
        recovered_job = None
        while time.monotonic() < wait_deadline:
            current = await job_repo.get_job(org.id, job.id)
            if current is not None and current.status == JobStatus.SUCCEEDED:
                recovered_job = current
                break
            await asyncio.sleep(0.25)

        assert recovered_job is not None, "Job did not recover within 15s after worker hard-kill"
        assert recovered_job.status == JobStatus.SUCCEEDED
        assert recovered_job.attempts == 2
        assert recovered_job.result == {"recovered": True}

        async with grpc_env.pool.acquire() as conn:
            attempt_rows = await conn.fetch(
                """
                SELECT id, attempt_no, outcome
                FROM job_attempts
                WHERE org_id = $1 AND job_id = $2
                ORDER BY attempt_no ASC
                """,
                org.id,
                job.id,
            )

        assert len(attempt_rows) == 2
        assert attempt_rows[0]["id"] == attempt_1_id
        assert attempt_rows[0]["outcome"] == "lease_expired"
        assert attempt_rows[1]["outcome"] == "succeeded"
        assert sum(1 for row in attempt_rows if row["outcome"] == "succeeded") == 1
    finally:
        if proc.returncode is None:
            with contextlib.suppress(ProcessLookupError):
                proc.kill()
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(proc.wait(), timeout=5.0)

        if recovery_task is not None:
            recovery_stop.set()
            with contextlib.suppress(TimeoutError, asyncio.CancelledError):
                await asyncio.wait_for(recovery_task, timeout=5.0)

        scheduler_stop.set()
        with contextlib.suppress(TimeoutError, asyncio.CancelledError):
            await asyncio.wait_for(scheduler_task, timeout=5.0)
