import asyncio
import contextlib
import os
import sys
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

from kiln.config import Settings
from kiln.scheduler.leader import LeaderElector
from kiln.scheduler.runner import SchedulerRunner
from kiln.store.pool import create_pool
from kiln.store.repo_crons import CronRepository
from kiln.store.repo_orgs import OrgRepository

_REPO_ROOT = Path(__file__).resolve().parents[2]
_SDK_DIR = _REPO_ROOT / "sdk"

_SUBPROCESS_SCHEDULER_CODE = """
import asyncio
import os
from kiln.config import Settings
from kiln.scheduler.leader import LeaderElector
from kiln.scheduler.runner import SchedulerRunner
from kiln.store.pool import create_pool

async def main() -> None:
    settings = Settings(
        database_url=os.environ["KILN_DATABASE_URL"],
        leader_lock_key=os.environ["KILN_TEST_LOCK_KEY"],
        leader_retry_interval_s=0.25,
        cron_interval_s=0.2,
        promote_interval_s=0.2,
        reaper_interval_s=0.5,
        dag_advance_interval_s=0.2,
        db_pool_min=1,
        db_pool_max=4,
    )
    pool = await create_pool(settings)
    elector = LeaderElector(
        dsn=settings.database_url,
        lock_key=settings.leader_lock_key,
        retry_interval_s=settings.leader_retry_interval_s,
        statement_cache_size=0,
    )
    runner = SchedulerRunner(pool=pool, wakeup=None, settings=settings, leader_elector=elector)
    stop_event = asyncio.Event()

    async def _announce() -> None:
        announced = False
        while not stop_event.is_set():
            if runner.is_leader and not announced:
                print("LEADER", flush=True)
                announced = True
            await asyncio.sleep(0.05)

    try:
        await asyncio.gather(runner.run(stop_event), _announce())
    finally:
        await pool.close()

asyncio.run(main())
"""


async def test_two_schedulers_only_one_leader(postgres_url: str) -> None:
    lock_key = f"chaos-lock-{uuid4().hex[:8]}"
    settings_1 = Settings(
        database_url=postgres_url,
        leader_lock_key=lock_key,
        leader_retry_interval_s=0.25,
        cron_interval_s=1.0,
        promote_interval_s=1.0,
        reaper_interval_s=1.0,
        dag_advance_interval_s=1.0,
        db_pool_min=1,
        db_pool_max=4,
    )
    settings_2 = Settings(
        database_url=postgres_url,
        leader_lock_key=lock_key,
        leader_retry_interval_s=0.25,
        cron_interval_s=1.0,
        promote_interval_s=1.0,
        reaper_interval_s=1.0,
        dag_advance_interval_s=1.0,
        db_pool_min=1,
        db_pool_max=4,
    )

    pool_1 = await create_pool(settings_1)
    pool_2 = await create_pool(settings_2)
    elector_1 = LeaderElector(dsn=postgres_url, lock_key=lock_key, retry_interval_s=0.25)
    elector_2 = LeaderElector(dsn=postgres_url, lock_key=lock_key, retry_interval_s=0.25)
    runner_1 = SchedulerRunner(
        pool=pool_1, wakeup=None, settings=settings_1, leader_elector=elector_1
    )
    runner_2 = SchedulerRunner(
        pool=pool_2, wakeup=None, settings=settings_2, leader_elector=elector_2
    )

    stop_event = asyncio.Event()
    t1 = asyncio.create_task(runner_1.run(stop_event))
    t2 = asyncio.create_task(runner_2.run(stop_event))

    try:
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            if runner_1.is_leader ^ runner_2.is_leader:
                break
            await asyncio.sleep(0.05)
        else:
            raise AssertionError("Neither scheduler acquired leadership")

        for _ in range(4):
            assert runner_1.is_leader ^ runner_2.is_leader
            await asyncio.sleep(0.15)
    finally:
        stop_event.set()
        await asyncio.gather(t1, t2)
        await pool_1.close()
        await pool_2.close()

    elector_3 = LeaderElector(dsn=postgres_url, lock_key=lock_key, retry_interval_s=0.25)
    try:
        assert await elector_3.try_acquire() is True
    finally:
        await elector_3.release()


async def test_scheduler_kill_standby_failover_no_cron_double_fire(postgres_url: str) -> None:
    lock_key = f"chaos-failover-{uuid4().hex[:8]}"
    admin_settings = Settings(database_url=postgres_url, db_pool_min=1, db_pool_max=4)
    pool = await create_pool(admin_settings)

    standby_settings = Settings(
        database_url=postgres_url,
        leader_lock_key=lock_key,
        leader_retry_interval_s=0.25,
        cron_interval_s=0.2,
        promote_interval_s=0.2,
        reaper_interval_s=0.5,
        dag_advance_interval_s=0.2,
        db_pool_min=1,
        db_pool_max=4,
    )
    standby_elector = LeaderElector(
        dsn=postgres_url,
        lock_key=lock_key,
        retry_interval_s=0.25,
    )
    standby_runner = SchedulerRunner(
        pool=pool,
        wakeup=None,
        settings=standby_settings,
        leader_elector=standby_elector,
    )
    standby_stop = asyncio.Event()
    standby_task: asyncio.Task[None] | None = None

    env = os.environ.copy()
    existing_pythonpath = env.get("PYTHONPATH", "")
    path_parts = [str(_REPO_ROOT), str(_SDK_DIR)]
    if existing_pythonpath:
        path_parts.append(existing_pythonpath)
    env["PYTHONPATH"] = os.pathsep.join(path_parts)
    env["PYTHONUNBUFFERED"] = "1"
    env["KILN_DATABASE_URL"] = postgres_url
    env["KILN_TEST_LOCK_KEY"] = lock_key

    proc: asyncio.subprocess.Process | None = None

    try:
        org_repo = OrgRepository(pool)
        org, _ = await org_repo.create_org_with_admin_key(
            name=f"failover-{uuid4().hex[:8]}",
            plan="pro",
        )
        cron_repo = CronRepository(pool)
        await cron_repo.create_cron(
            org_id=org.id,
            name="failover-cron",
            queue="failover-q",
            cron_expr="@every 60s",
            next_run_at=datetime.now(UTC) - timedelta(seconds=5),
        )

        # 1. Start active leader Scheduler A as a real subprocess
        proc = await asyncio.create_subprocess_exec(
            sys.executable,
            "-c",
            _SUBPROCESS_SCHEDULER_CODE,
            env=env,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        assert proc.stdout is not None
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline:
            line = (
                await asyncio.wait_for(
                    proc.stdout.readline(),
                    timeout=max(0.1, deadline - time.monotonic()),
                )
            ).decode("utf-8", errors="replace").strip()
            if not line:
                stderr_text = ""
                if proc.stderr is not None:
                    stderr_text = (await proc.stderr.read()).decode("utf-8", errors="replace")
                raise AssertionError(f"Scheduler A exited early: stderr={stderr_text}")
            if line == "LEADER":
                break

        # 2. Start Standby B and wait until cron fires exactly once under Leader A
        standby_task = asyncio.create_task(standby_runner.run(standby_stop))

        fire_deadline = time.monotonic() + 5.0
        async with pool.acquire() as conn:
            while time.monotonic() < fire_deadline:
                count = int(
                    await conn.fetchval(
                        "SELECT count(*)::integer FROM jobs WHERE org_id = $1",
                        org.id,
                    )
                )
                if count == 1:
                    break
                await asyncio.sleep(0.05)
            else:
                raise AssertionError("Leader Scheduler A did not fire due cron within 5s")

        assert standby_runner.is_leader is False

        # 3. Hard-kill Leader A and time Standby B takeover
        proc.kill()
        await asyncio.wait_for(proc.wait(), timeout=5.0)
        kill_t = time.monotonic()

        takeover_deadline = kill_t + 2.0
        while time.monotonic() < takeover_deadline:
            if standby_runner.is_leader:
                break
            await asyncio.sleep(0.02)
        else:
            raise AssertionError("Standby Scheduler B did not acquire leadership within 2.0s")

        takeover_s = time.monotonic() - kill_t
        print(f"\n[Stage 3 Benchmark] Scheduler failover takeover={takeover_s:.3f}s")
        assert takeover_s <= 2.0

        # Let Standby B run multiple cron ticks -> zero double-fire for the same slot
        await asyncio.sleep(0.8)
        async with pool.acquire() as conn:
            total_jobs = int(
                await conn.fetchval(
                    "SELECT count(*)::integer FROM jobs WHERE org_id = $1",
                    org.id,
                )
            )
        assert total_jobs == 1
    finally:
        if proc is not None and proc.returncode is None:
            proc.kill()
            with contextlib.suppress(Exception):
                await asyncio.wait_for(proc.wait(), timeout=5.0)
        standby_stop.set()
        if standby_task is not None:
            with contextlib.suppress(Exception):
                await standby_task
        await standby_elector.release()
        await pool.close()
