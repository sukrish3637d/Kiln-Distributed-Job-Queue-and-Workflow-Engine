"""Reproducible single-host benchmark suite for Kiln.

Measures:
  - Workload A: API Enqueue Throughput (Single vs. Batch=50)
  - Workload B: 1 / 2 / 4 Subprocess Worker Scaling Curve
  - Workload C: End-to-End Pickup Latency (Redis Wake-Ups vs. Polling Fallback)
  - Optional k6 verification (native `k6` or Docker `grafana/k6`)
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import math
import os
import platform
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import UUID

import asyncpg
import httpx
import orjson

# Ensure repo root and sdk/ are importable for direct script runs.
_SCRIPT_PATH = Path(__file__).resolve()
_REPO_ROOT = _SCRIPT_PATH.parent.parent
for _path_entry in (str(_REPO_ROOT), str(_REPO_ROOT / "sdk")):
    if _path_entry not in sys.path:
        sys.path.insert(0, _path_entry)

from kiln_sdk import ClaimedJob, JobContext, Worker  # noqa: E402

from kiln.config import Settings  # noqa: E402

_BENCH_BOOTSTRAP_TOKEN = "kiln-bench-bootstrap-token"


@dataclass(slots=True, frozen=True)
class HostSpecs:
    os_name: str
    cpu_model: str
    physical_cores: int | None
    logical_cores: int | None
    ram_gb: float | None
    python_version: str
    postgres_version: str
    redis_version: str
    docker_version: str | None


@dataclass(slots=True, frozen=True)
class BenchParams:
    single_total: int
    single_concurrency: int
    batch_size: int
    batch_count: int
    batch_concurrency: int
    scale_jobs: int
    scale_concurrency: int
    pickup_jobs: int
    k6_duration_s: int


def _free_port(host: str = "127.0.0.1") -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind((host, 0))
        return int(sock.getsockname()[1])


def _percentile(sorted_vals: list[float], pct: float) -> float:
    if not sorted_vals:
        return 0.0
    if len(sorted_vals) == 1:
        return sorted_vals[0]
    rank = (len(sorted_vals) - 1) * (pct / 100.0)
    low = math.floor(rank)
    high = math.ceil(rank)
    if low == high:
        return sorted_vals[low]
    weight = rank - low
    return sorted_vals[low] * (1.0 - weight) + sorted_vals[high] * weight


def _latency_stats(samples_ms: list[float]) -> dict[str, float]:
    ordered = sorted(samples_ms)
    return {
        "p50": round(_percentile(ordered, 50.0), 2),
        "p95": round(_percentile(ordered, 95.0), 2),
        "p99": round(_percentile(ordered, 99.0), 2),
        "min": round(ordered[0], 2) if ordered else 0.0,
        "max": round(ordered[-1], 2) if ordered else 0.0,
    }


def _collect_sync_host_info() -> tuple[str, str, int | None, float | None, str | None]:
    os_desc = f"{platform.system()} {platform.release()} ({platform.version()})"
    cpu_model = platform.processor() or "unknown"
    physical_cores: int | None = None
    ram_gb: float | None = None
    docker_ver: str | None = None

    docker_bin = shutil.which("docker")
    if docker_bin:
        proc = subprocess.run(
            [docker_bin, "--version"],
            capture_output=True,
            text=True,
            check=False,
        )
        if proc.returncode == 0 and proc.stdout.strip():
            docker_ver = proc.stdout.strip()

    if platform.system() == "Windows":
        ps_cmd = (
            "$os = (Get-CimInstance Win32_OperatingSystem); "
            "$cpu = (Get-CimInstance Win32_Processor | Select-Object -First 1); "
            "$cs = (Get-CimInstance Win32_ComputerSystem); "
            "[Console]::OutputEncoding = [System.Text.Encoding]::UTF8; "
            "Write-Output ($os.Caption + ' ' + $os.Version + ' ' + $os.OSArchitecture); "
            "Write-Output $cpu.Name; "
            "Write-Output $cpu.NumberOfCores; "
            "Write-Output ([math]::Round($cs.TotalPhysicalMemory / 1GB, 2))"
        )
        ps_proc = subprocess.run(
            ["powershell", "-NoProfile", "-Command", ps_cmd],
            capture_output=True,
            text=True,
            check=False,
        )
        if ps_proc.returncode == 0:
            lines = [line.strip() for line in ps_proc.stdout.splitlines() if line.strip()]
            if len(lines) >= 4:
                os_desc = lines[0]
                cpu_model = lines[1]
                with contextlib.suppress(ValueError):
                    physical_cores = int(lines[2])
                with contextlib.suppress(ValueError):
                    ram_gb = float(lines[3])

    return os_desc, cpu_model, physical_cores, ram_gb, docker_ver


async def _collect_db_and_redis_versions(
    dsn: str,
    redis_url: str,
) -> tuple[str, str]:
    conn = await asyncpg.connect(dsn)
    try:
        pg_ver = str(await conn.fetchval("SELECT version()"))
    finally:
        await conn.close()

    redis_ver = "unknown"
    try:
        import redis.asyncio as aioredis

        client = aioredis.from_url(redis_url, decode_responses=True, socket_connect_timeout=2.0)
        try:
            info: dict[str, Any] = await client.info("server")
            redis_ver = f"Redis {info.get('redis_version', 'unknown')}"
        finally:
            await client.aclose()
    except Exception as exc:
        redis_ver = f"unavailable ({exc})"

    return pg_ver, redis_ver


def _service_env(
    *,
    dsn: str,
    redis_url: str,
    grpc_port: int,
    claim_poll_interval_s: float = 1.0,
) -> dict[str, str]:
    env = os.environ.copy()
    env["KILN_DATABASE_URL"] = dsn
    env["KILN_REDIS_URL"] = redis_url
    env["KILN_BOOTSTRAP_TOKEN"] = _BENCH_BOOTSTRAP_TOKEN
    env["KILN_DB_POOL_MIN"] = "4"
    env["KILN_DB_POOL_MAX"] = "16"
    env["KILN_GRPC_HOST"] = "127.0.0.1"
    env["KILN_GRPC_PORT"] = str(grpc_port)
    env["KILN_CLAIM_POLL_INTERVAL_S"] = str(claim_poll_interval_s)
    env["KILN_METRICS_ENABLED"] = "false"
    env["KILN_OTEL_ENABLED"] = "false"
    env["KILN_LOG_LEVEL"] = "WARNING"
    env["KILN_LOG_JSON"] = "false"
    env["KILN_RATE_LIMIT_ENABLED"] = "true"
    env["KILN_RATE_LIMIT_LOCAL_FALLBACK"] = "true"
    python_path_parts = [str(_REPO_ROOT), str(_REPO_ROOT / "sdk")]
    if env.get("PYTHONPATH"):
        python_path_parts.append(env["PYTHONPATH"])
    env["PYTHONPATH"] = os.pathsep.join(python_path_parts)
    return env


async def _terminate_proc(proc: asyncio.subprocess.Process | None) -> None:
    if proc is None or proc.returncode is not None:
        return
    with contextlib.suppress(ProcessLookupError):
        proc.terminate()
    try:
        await asyncio.wait_for(proc.wait(), timeout=5.0)
    except TimeoutError:
        with contextlib.suppress(ProcessLookupError):
            proc.kill()
        with contextlib.suppress(Exception):
            await proc.wait()


async def _start_api(
    *,
    host: str,
    port: int,
    env: dict[str, str],
) -> asyncio.subprocess.Process:
    proc = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "uvicorn",
        "kiln.api.app:app",
        "--host",
        host,
        "--port",
        str(port),
        "--loop",
        "auto",
        "--http",
        "httptools",
        "--log-level",
        "warning",
        "--no-access-log",
        cwd=str(_REPO_ROOT),
        env=env,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    deadline = time.monotonic() + 20.0
    async with httpx.AsyncClient(timeout=2.0) as client:
        while time.monotonic() < deadline:
            if proc.returncode is not None:
                err_b = await proc.stderr.read() if proc.stderr else b""
                raise RuntimeError(
                    f"kiln-api exited early ({proc.returncode}): {err_b.decode(errors='replace')}"
                )
            with contextlib.suppress(httpx.HTTPError):
                resp = await client.get(f"http://127.0.0.1:{port}/readyz")
                if resp.status_code == 200:
                    return proc
            await asyncio.sleep(0.1)
    await _terminate_proc(proc)
    raise TimeoutError("Timed out waiting for kiln-api /readyz.")


async def _start_dispatcher(
    *,
    port: int,
    env: dict[str, str],
) -> asyncio.subprocess.Process:
    proc = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "kiln.dispatch.server",
        cwd=str(_REPO_ROOT),
        env=env,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    deadline = time.monotonic() + 20.0
    while time.monotonic() < deadline:
        if proc.returncode is not None:
            err_b = await proc.stderr.read() if proc.stderr else b""
            raise RuntimeError(
                f"kiln-dispatch exited early ({proc.returncode}): {err_b.decode(errors='replace')}"
            )
        try:
            _reader, writer = await asyncio.open_connection("127.0.0.1", port)
            writer.close()
            await writer.wait_closed()
            return proc
        except OSError:
            await asyncio.sleep(0.1)
    await _terminate_proc(proc)
    raise TimeoutError(f"Timed out waiting for kiln-dispatch on port {port}.")


async def _create_bench_org(
    client: httpx.AsyncClient,
    name: str,
) -> tuple[UUID, str]:
    resp = await client.post(
        "/v1/orgs",
        headers={"X-Bootstrap-Token": _BENCH_BOOTSTRAP_TOKEN},
        json={"name": name, "plan": "pro"},
    )
    if resp.status_code != 201:
        raise RuntimeError(f"Failed to create benchmark org: {resp.status_code} {resp.text}")
    payload = resp.json()
    org_id = UUID(str(payload["org"]["id"]))
    api_key = str(payload["api_key"])

    quota_resp = await client.patch(
        "/v1/org/quotas",
        headers={"Authorization": f"Bearer {api_key}"},
        json={
            "rate_limit_rps": 100000.0,
            "rate_limit_burst": 200000,
            "quota_max_daily_jobs": 500000,
            "quota_max_active_jobs": 200000,
            "quota_max_queues": 1000,
        },
    )
    if quota_resp.status_code != 200:
        raise RuntimeError(
            f"Failed to raise org quotas: {quota_resp.status_code} {quota_resp.text}"
        )
    return org_id, api_key


async def _run_workload_a(
    base_url: str,
    api_key: str,
    params: BenchParams,
) -> dict[str, Any]:
    headers = {
        "Authorization": f"Bearer {api_key}",
        "Content-Type": "application/json",
    }
    limits = httpx.Limits(
        max_connections=max(params.single_concurrency, params.batch_concurrency) + 8,
        max_keepalive_connections=max(params.single_concurrency, params.batch_concurrency) + 8,
    )
    async with httpx.AsyncClient(base_url=base_url, timeout=30.0, limits=limits) as client:
        # Warm-up 50 single requests
        warm_body = orjson.dumps(
            {"queue": "bench-a-warm", "payload": {"w": 1}, "priority": 5}
        )
        for _ in range(50):
            r = await client.post("/v1/jobs", headers=headers, content=warm_body)
            if r.status_code not in (200, 201):
                raise RuntimeError(f"Warmup failed: {r.status_code} {r.text}")

        # Single enqueue benchmark
        single_body = orjson.dumps(
            {"queue": "bench-a-single", "payload": {"mode": "single", "n": 1}, "priority": 5}
        )
        single_latencies: list[float] = []
        single_errors = 0
        per_worker = params.single_total // params.single_concurrency
        remainder = params.single_total % params.single_concurrency

        async def _single_worker(count: int) -> None:
            nonlocal single_errors
            local_lats: list[float] = []
            for _ in range(count):
                t0 = time.perf_counter()
                resp = await client.post("/v1/jobs", headers=headers, content=single_body)
                local_lats.append((time.perf_counter() - t0) * 1000.0)
                if resp.status_code not in (200, 201):
                    single_errors += 1
            single_latencies.extend(local_lats)

        t0_single = time.perf_counter()
        await asyncio.gather(
            *(
                _single_worker(per_worker + (1 if idx < remainder else 0))
                for idx in range(params.single_concurrency)
            )
        )
        single_wall_s = time.perf_counter() - t0_single

        # Batch warm-up (5 batches)
        batch_body = orjson.dumps(
            {
                "jobs": [
                    {"queue": "bench-a-batch", "payload": {"idx": idx}, "priority": 5}
                    for idx in range(params.batch_size)
                ]
            }
        )
        for _ in range(5):
            rb = await client.post("/v1/jobs:batch", headers=headers, content=batch_body)
            if rb.status_code not in (200, 201):
                raise RuntimeError(f"Batch warmup failed: {rb.status_code} {rb.text}")

        # Batch enqueue benchmark
        batch_latencies: list[float] = []
        batch_errors = 0
        b_per_worker = params.batch_count // params.batch_concurrency
        b_rem = params.batch_count % params.batch_concurrency

        async def _batch_worker(count: int) -> None:
            nonlocal batch_errors
            local_lats: list[float] = []
            for _ in range(count):
                t0 = time.perf_counter()
                resp = await client.post("/v1/jobs:batch", headers=headers, content=batch_body)
                local_lats.append((time.perf_counter() - t0) * 1000.0)
                if resp.status_code not in (200, 201):
                    batch_errors += 1
            batch_latencies.extend(local_lats)

        t0_batch = time.perf_counter()
        await asyncio.gather(
            *(
                _batch_worker(b_per_worker + (1 if idx < b_rem else 0))
                for idx in range(params.batch_concurrency)
            )
        )
        batch_wall_s = time.perf_counter() - t0_batch

    total_batch_jobs = params.batch_count * params.batch_size
    single_rps = params.single_total / single_wall_s
    batch_rps = params.batch_count / batch_wall_s
    batch_jobs_s = total_batch_jobs / batch_wall_s
    return {
        "single": {
            "requests": params.single_total,
            "jobs": params.single_total,
            "concurrency": params.single_concurrency,
            "duration_s": round(single_wall_s, 3),
            "requests_per_sec": round(single_rps, 2),
            "jobs_per_sec": round(single_rps, 2),
            "latency_ms": _latency_stats(single_latencies),
            "errors": single_errors,
        },
        "batch": {
            "requests": params.batch_count,
            "batch_size": params.batch_size,
            "jobs": total_batch_jobs,
            "concurrency": params.batch_concurrency,
            "duration_s": round(batch_wall_s, 3),
            "requests_per_sec": round(batch_rps, 2),
            "jobs_per_sec": round(batch_jobs_s, 2),
            "latency_ms": _latency_stats(batch_latencies),
            "errors": batch_errors,
        },
    }


async def _seed_queue_via_batch(
    base_url: str,
    api_key: str,
    queue: str,
    total_jobs: int,
    chunk_size: int = 400,
) -> None:
    headers = {
        "Authorization": f"Bearer {api_key}",
        "Content-Type": "application/json",
    }
    async with httpx.AsyncClient(base_url=base_url, timeout=30.0) as client:
        remaining = total_jobs
        idx = 0
        while remaining > 0:
            take = min(chunk_size, remaining)
            body = orjson.dumps(
                {
                    "jobs": [
                        {"queue": queue, "payload": {"i": idx + offset}, "priority": 5}
                        for offset in range(take)
                    ]
                }
            )
            resp = await client.post("/v1/jobs:batch", headers=headers, content=body)
            if resp.status_code not in (200, 201):
                raise RuntimeError(f"Seed failed: {resp.status_code} {resp.text}")
            remaining -= take
            idx += take


async def _wait_files_exist(paths: list[Path], timeout_s: float = 20.0) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if all(p.exists() for p in paths):
            return
        await asyncio.sleep(0.01)
    missing = [str(p) for p in paths if not p.exists()]
    raise TimeoutError(f"Timed out waiting for worker ready signals: {missing}")


async def _run_workload_b(
    *,
    base_url: str,
    grpc_addr: str,
    dsn: str,
    org_id: UUID,
    api_key: str,
    params: BenchParams,
) -> list[dict[str, Any]]:
    results: list[dict[str, Any]] = []
    baseline_jobs_s: float | None = None
    conn = await asyncpg.connect(dsn)
    try:
        for worker_count in (1, 2, 4):
            queue = f"bench-scale-w{worker_count}"
            await _seed_queue_via_batch(base_url, api_key, queue, params.scale_jobs)

            with tempfile.TemporaryDirectory(prefix=f"kiln-bench-w{worker_count}-") as tmp_dir:
                tmp_path = Path(tmp_dir)
                go_file = tmp_path / "go.flag"
                ready_files = [tmp_path / f"ready-{i}.flag" for i in range(worker_count)]
                procs: list[asyncio.subprocess.Process] = []
                try:
                    for ready_file in ready_files:
                        proc = await asyncio.create_subprocess_exec(
                            sys.executable,
                            "-u",
                            str(_SCRIPT_PATH),
                            "--worker-subproc",
                            "--addr",
                            grpc_addr,
                            "--api-key",
                            api_key,
                            "--queue",
                            queue,
                            "--concurrency",
                            str(params.scale_concurrency),
                            "--ready-file",
                            str(ready_file),
                            "--go-file",
                            str(go_file),
                            cwd=str(_REPO_ROOT),
                            stdout=asyncio.subprocess.PIPE,
                            stderr=asyncio.subprocess.PIPE,
                        )
                        procs.append(proc)

                    await _wait_files_exist(ready_files)
                    t0 = time.perf_counter()
                    await asyncio.to_thread(go_file.write_text, "go", encoding="utf-8")

                    deadline = t0 + 180.0
                    while True:
                        row = await conn.fetchrow(
                            """
                            SELECT
                                count(*) FILTER (WHERE status = 'succeeded') AS ok_cnt,
                                count(*) FILTER (WHERE status IN ('dead', 'cancelled')) AS bad_cnt
                            FROM jobs
                            WHERE org_id = $1 AND queue = $2
                            """,
                            org_id,
                            queue,
                        )
                        ok_cnt = int(row["ok_cnt"]) if row is not None else 0
                        bad_cnt = int(row["bad_cnt"]) if row is not None else 0
                        if bad_cnt > 0:
                            raise RuntimeError(
                                f"Worker scaling test saw {bad_cnt} failed/cancelled jobs."
                            )
                        if ok_cnt >= params.scale_jobs:
                            break
                        if time.perf_counter() > deadline:
                            raise TimeoutError(
                                f"Timed out waiting for {queue} ({ok_cnt}/{params.scale_jobs})."
                            )
                        await asyncio.sleep(0.02)

                    drain_s = time.perf_counter() - t0
                finally:
                    await asyncio.gather(*(_terminate_proc(p) for p in procs))

            lat_row = await conn.fetchrow(
                """
                SELECT
                    percentile_cont(0.50) WITHIN GROUP (
                        ORDER BY EXTRACT(EPOCH FROM (ja.finished_at - ja.started_at)) * 1000.0
                    ) AS p50_ms,
                    percentile_cont(0.95) WITHIN GROUP (
                        ORDER BY EXTRACT(EPOCH FROM (ja.finished_at - ja.started_at)) * 1000.0
                    ) AS p95_ms,
                    percentile_cont(0.99) WITHIN GROUP (
                        ORDER BY EXTRACT(EPOCH FROM (ja.finished_at - ja.started_at)) * 1000.0
                    ) AS p99_ms
                FROM job_attempts ja
                JOIN jobs j ON j.id = ja.job_id AND j.org_id = ja.org_id
                WHERE j.org_id = $1 AND j.queue = $2 AND ja.finished_at IS NOT NULL
                """,
                org_id,
                queue,
            )

            jobs_s = params.scale_jobs / drain_s
            if baseline_jobs_s is None:
                baseline_jobs_s = jobs_s
            speedup = jobs_s / baseline_jobs_s if baseline_jobs_s > 0 else 1.0
            efficiency_pct = (speedup / worker_count) * 100.0

            results.append(
                {
                    "workers": worker_count,
                    "concurrency_per_worker": params.scale_concurrency,
                    "total_jobs": params.scale_jobs,
                    "drain_s": round(drain_s, 3),
                    "jobs_per_sec": round(jobs_s, 2),
                    "speedup": round(speedup, 2),
                    "parallel_efficiency_pct": round(efficiency_pct, 1),
                    "claim_to_complete_ms": {
                        "p50": round(float(lat_row["p50_ms"] or 0.0), 2) if lat_row else 0.0,
                        "p95": round(float(lat_row["p95_ms"] or 0.0), 2) if lat_row else 0.0,
                        "p99": round(float(lat_row["p99_ms"] or 0.0), 2) if lat_row else 0.0,
                    },
                }
            )
    finally:
        await conn.close()
    return results


async def _measure_pickup_mode(
    *,
    mode_name: str,
    base_url: str,
    grpc_addr: str,
    dsn: str,
    org_id: UUID,
    api_key: str,
    queue: str,
    job_count: int,
) -> dict[str, Any]:
    conn = await asyncpg.connect(dsn)
    headers = {"Authorization": f"Bearer {api_key}", "Content-Type": "application/json"}
    try:
        with tempfile.TemporaryDirectory(prefix=f"kiln-pickup-{mode_name}-") as tmp_dir:
            tmp_path = Path(tmp_dir)
            ready_file = tmp_path / "ready.flag"
            go_file = tmp_path / "go.flag"
            proc = await asyncio.create_subprocess_exec(
                sys.executable,
                "-u",
                str(_SCRIPT_PATH),
                "--worker-subproc",
                "--addr",
                grpc_addr,
                "--api-key",
                api_key,
                "--queue",
                queue,
                "--concurrency",
                "1",
                "--ready-file",
                str(ready_file),
                "--go-file",
                str(go_file),
                cwd=str(_REPO_ROOT),
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            try:
                await _wait_files_exist([ready_file])
                await asyncio.to_thread(go_file.write_text, "go", encoding="utf-8")

                # Wait until the worker has registered and entered its idle Claim loop
                reg_deadline = time.monotonic() + 15.0
                while time.monotonic() < reg_deadline:
                    cnt = int(
                        await conn.fetchval(
                            """
                            SELECT count(*) FROM workers
                            WHERE org_id = $1 AND queues @> ARRAY[$2::text]
                            """,
                            org_id,
                            queue,
                        )
                        or 0
                    )
                    if cnt >= 1:
                        break
                    await asyncio.sleep(0.02)
                await asyncio.sleep(0.35)

                async with httpx.AsyncClient(base_url=base_url, timeout=30.0) as client:
                    # One throwaway warm-up job so gRPC HTTP/2 channel & DB statements are warm
                    warm = await client.post(
                        "/v1/jobs",
                        headers=headers,
                        content=orjson.dumps({"queue": queue, "payload": {"warm": True}}),
                    )
                    if warm.status_code not in (200, 201):
                        raise RuntimeError(f"Pickup warmup failed: {warm.status_code}")
                    warm_id = UUID(str(warm.json()["id"]))
                    while True:
                        st = await conn.fetchval("SELECT status FROM jobs WHERE id = $1", warm_id)
                        if st == "succeeded":
                            break
                        await asyncio.sleep(0.01)
                    await asyncio.sleep(0.08)

                    measured_ids: list[UUID] = []
                    for i in range(job_count):
                        resp = await client.post(
                            "/v1/jobs",
                            headers=headers,
                            content=orjson.dumps({"queue": queue, "payload": {"seq": i}}),
                        )
                        if resp.status_code not in (200, 201):
                            raise RuntimeError(
                                f"Pickup enqueue failed: {resp.status_code} {resp.text}"
                            )
                        jid = UUID(str(resp.json()["id"]))
                        measured_ids.append(jid)
                        poll_deadline = time.monotonic() + 10.0
                        while time.monotonic() < poll_deadline:
                            st = await conn.fetchval("SELECT status FROM jobs WHERE id = $1", jid)
                            if st == "succeeded":
                                break
                            await asyncio.sleep(0.005)
                        else:
                            raise TimeoutError(f"Timed out waiting for pickup job {jid}")
                        await asyncio.sleep(0.06)

                rows = await conn.fetch(
                    """
                    SELECT
                        EXTRACT(EPOCH FROM (ja.started_at - j.created_at)) * 1000.0 AS pickup_ms,
                        EXTRACT(EPOCH FROM (j.finished_at - j.created_at)) * 1000.0 AS e2e_ms
                    FROM jobs j
                    JOIN job_attempts ja ON ja.job_id = j.id AND ja.org_id = j.org_id
                    WHERE j.org_id = $1 AND j.id = ANY($2::uuid[])
                    ORDER BY j.created_at ASC
                    """,
                    org_id,
                    measured_ids,
                )
                pickup_vals = [max(0.0, float(r["pickup_ms"])) for r in rows]
                e2e_vals = [max(0.0, float(r["e2e_ms"])) for r in rows]
                return {
                    "mode": mode_name,
                    "jobs": len(rows),
                    "enqueue_to_claim_ms": _latency_stats(pickup_vals),
                    "enqueue_to_complete_ms": _latency_stats(e2e_vals),
                }
            finally:
                await _terminate_proc(proc)
    finally:
        await conn.close()


async def _run_k6_case(
    *,
    k6_runner: tuple[str, list[str]],
    base_url: str,
    api_key: str,
    mode: str,
    vus: int,
    batch_size: int,
    duration_s: int,
) -> dict[str, Any]:
    kind, prefix = k6_runner
    if kind == "docker":
        cmd = [
            *prefix,
            "-e",
            f"KILN_BASE_URL={base_url}",
            "-e",
            f"KILN_API_KEY={api_key}",
            "-e",
            f"QUEUE=bench-k6-{mode}",
            "-e",
            f"MODE={mode}",
            "-e",
            f"BATCH_SIZE={batch_size}",
            "-e",
            f"VUS={vus}",
            "-e",
            f"DURATION={duration_s}s",
            "grafana/k6:latest",
            "run",
            "/bench/api_enqueue_k6.js",
        ]
    else:
        cmd = [
            *prefix,
            "-e",
            f"KILN_BASE_URL={base_url}",
            "-e",
            f"KILN_API_KEY={api_key}",
            "-e",
            f"QUEUE=bench-k6-{mode}",
            "-e",
            f"MODE={mode}",
            "-e",
            f"BATCH_SIZE={batch_size}",
            "-e",
            f"VUS={vus}",
            "-e",
            f"DURATION={duration_s}s",
            str(_REPO_ROOT / "benchmarks" / "api_enqueue_k6.js"),
        ]

    proc = await asyncio.create_subprocess_exec(
        *cmd,
        cwd=str(_REPO_ROOT),
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    out_b, err_b = await proc.communicate()
    stdout_text = out_b.decode(errors="replace")
    stderr_text = err_b.decode(errors="replace")
    if proc.returncode != 0:
        raise RuntimeError(
            f"k6 {mode} exited {proc.returncode}:\n{stdout_text}\n{stderr_text}"
        )

    parsed_summary: dict[str, Any] = {}
    for line in stdout_text.splitlines():
        if line.startswith("K6_JSON_SUMMARY="):
            loaded = orjson.loads(line.removeprefix("K6_JSON_SUMMARY="))
            if isinstance(loaded, dict):
                parsed_summary = loaded
            break
    return {
        "summary": parsed_summary,
        "stdout": stdout_text.strip(),
    }


async def _detect_k6_runner() -> tuple[tuple[str, list[str]] | None, str]:
    k6_bin = shutil.which("k6")
    if k6_bin:
        return ("native", [k6_bin, "run"]), f"native ({k6_bin})"

    docker_bin = shutil.which("docker")
    if not docker_bin:
        return None, "Neither `k6` nor `docker` was found on PATH."

    inspect_proc = await asyncio.create_subprocess_exec(
        docker_bin,
        "image",
        "inspect",
        "grafana/k6:latest",
        stdout=asyncio.subprocess.DEVNULL,
        stderr=asyncio.subprocess.DEVNULL,
    )
    if await inspect_proc.wait() != 0:
        return None, "Docker image `grafana/k6:latest` is not present locally."

    bench_dir = str((_REPO_ROOT / "benchmarks").resolve())
    return (
        "docker",
        [
            docker_bin,
            "run",
            "--rm",
            "--add-host=host.docker.internal:host-gateway",
            "-v",
            f"{bench_dir}:/bench:ro",
        ],
    ), "docker (grafana/k6:latest)"


def _ascii_scaling_chart(rows: list[dict[str, Any]]) -> str:
    if not rows:
        return ""
    max_jps = max(float(r["jobs_per_sec"]) for r in rows) or 1.0
    width = 36
    lines: list[str] = []
    for row in rows:
        w = int(row["workers"])
        jps = float(row["jobs_per_sec"])
        filled = max(1, round((jps / max_jps) * width))
        bar = "#" * filled
        lines.append(f"{w} worker(s) | {bar:<{width}} {jps:>8.1f} jobs/s ({row['speedup']}x)")
    return "\n".join(lines)


def _format_markdown(report: dict[str, Any]) -> str:
    specs: dict[str, Any] = report["environment"]
    wa: dict[str, Any] = report["workload_a"]
    wb: list[dict[str, Any]] = report["workload_b"]
    wc: dict[str, Any] = report["workload_c"]
    k6_info: dict[str, Any] = report["k6"]

    redis_m = wc["redis_wakeup"]
    poll_m = wc["polling_fallback"]
    lines = [
        "# Kiln Benchmarks",
        "",
        (
            f"Generated: `{report['generated_at']}` via "
            "[`benchmarks/bench_kiln.py`](../benchmarks/bench_kiln.py)."
        ),
        "",
        "## Test Environment",
        "",
        "| Component | Specification |",
        "| --- | --- |",
        f"| OS | `{specs['os']}` |",
        (
            f"| CPU | `{specs['cpu_model']}` "
            f"({specs['physical_cores']}C / {specs['logical_cores']}T) |"
        ),
        f"| Memory | `{specs['ram_gb']} GB` |",
        f"| Python | `{specs['python_version']}` |",
        f"| PostgreSQL | `{specs['postgres_version']}` |",
        f"| Redis | `{specs['redis_version']}` |",
        f"| Docker | `{specs['docker_version'] or 'n/a'}` |",
        "",
        "## Methodology & Single-Host Caveats",
        "",
        "- **Co-located single-host setup:** `kiln-api` (`uvicorn --http httptools`), "
        "`kiln-dispatch` (`grpc.aio`), worker OS subprocesses, PostgreSQL 16 (Docker), and "
        "Redis 7 (Docker) all share one local laptop CPU/NVMe/loopback stack. Treat these as "
        "reproducible single-host baseline numbers, not multi-node cluster ceiling capacity.",
        "- **Clean isolation:** Each run bootstraps a fresh temporary org (`PATCH /v1/org/quotas` "
        "raised to `100,000 RPS / 200,000 burst`, `500,000 daily`, `200,000 active` jobs so "
        "measurement reflects real API/DB/gRPC work rather than artificial HTTP `429` throttling) "
        "and deletes the temporary org (`ON DELETE CASCADE`) on exit.",
        "- **Warm-up & subprocess barriers:** Workload A warms up with 50 single requests and 5 "
        "batches before timing. Workload B seeds all pending jobs via `POST /v1/jobs:batch`, "
        "waits until all `N` OS subprocesses finish importing Python/gRPC and write ready "
        "signals, then releases a shared barrier (`go.flag`).",
        "",
        "## Workload A — API Enqueue Throughput (Single vs. Batch=50)",
        "",
        (
            "| Mode | Concurrency | Requests | Jobs | Duration (s) | Req/s | Jobs/s "
            "| p50 (ms) | p95 (ms) | p99 (ms) | Errors |"
        ),
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
        (
            f"| Single (`POST /v1/jobs`) | {wa['single']['concurrency']} | "
            f"{wa['single']['requests']:,} | {wa['single']['jobs']:,} | "
            f"{wa['single']['duration_s']:.3f} | {wa['single']['requests_per_sec']:.2f} | "
            f"{wa['single']['jobs_per_sec']:.2f} | {wa['single']['latency_ms']['p50']:.2f} | "
            f"{wa['single']['latency_ms']['p95']:.2f} | {wa['single']['latency_ms']['p99']:.2f} | "
            f"{wa['single']['errors']} |"
        ),
        (
            f"| Batch=50 (`POST /v1/jobs:batch`) | {wa['batch']['concurrency']} | "
            f"{wa['batch']['requests']:,} | {wa['batch']['jobs']:,} | "
            f"{wa['batch']['duration_s']:.3f} | {wa['batch']['requests_per_sec']:.2f} | "
            f"**{wa['batch']['jobs_per_sec']:.2f}** | {wa['batch']['latency_ms']['p50']:.2f} | "
            f"{wa['batch']['latency_ms']['p95']:.2f} | {wa['batch']['latency_ms']['p99']:.2f} | "
            f"{wa['batch']['errors']} |"
        ),
        "",
        "## Workload B — Subprocess Worker Scaling Curve (1 / 2 / 4 Workers)",
        "",
        (
            f"Each worker process runs `kiln_sdk.Worker` with "
            f"`concurrency={wb[0]['concurrency_per_worker']}` "
            f"draining `{wb[0]['total_jobs']:,}` no-op jobs per run:"
        ),
        "",
        (
            "| Workers | Jobs | Drain Time (s) | Throughput (jobs/s) | Speedup vs 1W "
            "| Efficiency | Claim-to-Complete p50 / p95 / p99 (ms) |"
        ),
        "| ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for row in wb:
        c2c = row["claim_to_complete_ms"]
        lines.append(
            f"| {row['workers']} | {row['total_jobs']:,} | {row['drain_s']:.3f} | "
            f"{row['jobs_per_sec']:.2f} | {row['speedup']:.2f}x | "
            f"{row['parallel_efficiency_pct']:.1f}% | "
            f"{c2c['p50']:.2f} / {c2c['p95']:.2f} / {c2c['p99']:.2f} |"
        )

    lines.extend(
        [
            "",
            "```text",
            _ascii_scaling_chart(wb),
            "```",
            "",
            "## Workload C — Pickup Latency (Redis Wake-Ups vs. Polling Fallback)",
            "",
            (
                f"Sequential trickle of `{redis_m['jobs']}` single jobs against "
                "1 idle worker (`concurrency=1`):"
            ),
            "",
            (
                "| Mode | Jobs | Enqueue-to-Claim p50 / p95 / p99 (ms) "
                "| Enqueue-to-Complete p50 / p95 / p99 (ms) |"
            ),
            "| --- | ---: | ---: | ---: |",
            (
                f"| Redis Wake-Ups (`redis://localhost:6379`) | {redis_m['jobs']} | "
                f"{redis_m['enqueue_to_claim_ms']['p50']:.2f} / "
                f"{redis_m['enqueue_to_claim_ms']['p95']:.2f} / "
                f"{redis_m['enqueue_to_claim_ms']['p99']:.2f} | "
                f"{redis_m['enqueue_to_complete_ms']['p50']:.2f} / "
                f"{redis_m['enqueue_to_complete_ms']['p95']:.2f} / "
                f"{redis_m['enqueue_to_complete_ms']['p99']:.2f} |"
            ),
            (
                f"| Polling Fallback (`claim_poll_interval_s=1.0`, unreachable Redis) | "
                f"{poll_m['jobs']} | "
                f"{poll_m['enqueue_to_claim_ms']['p50']:.2f} / "
                f"{poll_m['enqueue_to_claim_ms']['p95']:.2f} / "
                f"{poll_m['enqueue_to_claim_ms']['p99']:.2f} | "
                f"{poll_m['enqueue_to_complete_ms']['p50']:.2f} / "
                f"{poll_m['enqueue_to_complete_ms']['p95']:.2f} / "
                f"{poll_m['enqueue_to_complete_ms']['p99']:.2f} |"
            ),
            "",
            "## `k6` Load Test (`benchmarks/api_enqueue_k6.js`)",
            "",
        ]
    )

    if k6_info.get("status") == "ran":
        k6_s = k6_info["single"]["summary"]
        k6_b = k6_info["batch"]["summary"]
        lines.extend(
            [
                f"Runner: `{k6_info['runner']}`",
                "",
                (
                    "| Mode | VUs | Duration (s) | Requests | Jobs | Req/s | Jobs/s "
                    "| p50 / p95 / p99 (ms) | Error % |"
                ),
                "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
                (
                    f"| `single` | {k6_s['vus']} | {k6_s['duration_s']} | "
                    f"{k6_s['total_requests']:,} | {k6_s['total_jobs']:,} | "
                    f"{k6_s['requests_per_sec']:.2f} | {k6_s['jobs_per_sec']:.2f} | "
                    f"{k6_s['latency_ms']['p50']:.2f} / {k6_s['latency_ms']['p95']:.2f} / "
                    f"{k6_s['latency_ms']['p99']:.2f} | {k6_s['error_rate_pct']:.4f}% |"
                ),
                (
                    f"| `batch` (`50`) | {k6_b['vus']} | {k6_b['duration_s']} | "
                    f"{k6_b['total_requests']:,} | {k6_b['total_jobs']:,} | "
                    f"{k6_b['requests_per_sec']:.2f} | **{k6_b['jobs_per_sec']:.2f}** | "
                    f"{k6_b['latency_ms']['p50']:.2f} / {k6_b['latency_ms']['p95']:.2f} / "
                    f"{k6_b['latency_ms']['p99']:.2f} | {k6_b['error_rate_pct']:.4f}% |"
                ),
                "",
                "```text",
                k6_info["single"]["stdout"],
                "",
                k6_info["batch"]["stdout"],
                "```",
            ]
        )
    else:
        lines.extend(
            [
                f"Status: `{k6_info.get('status', 'skipped')}` — {k6_info.get('reason', 'n/a')}",
                "",
                "Ready-to-run command once `kiln-api` is listening:",
                "",
                "```bash",
                "k6 run -e KILN_BASE_URL=http://127.0.0.1:8000 -e KILN_API_KEY=<key> "
                "-e MODE=batch -e BATCH_SIZE=50 benchmarks/api_enqueue_k6.js",
                "```",
            ]
        )

    lines.extend(
        [
            "",
            "## Stage 5 Optimization Cross-Reference",
            "",
            "- SQL query plans & buffer usage across `25,000` seeded rows + `1,000`-step DAG: "
            "[`docs/EXPLAIN_PLANS.md`](./EXPLAIN_PLANS.md).",
            "- Incremental DAG advancement reduced per-completion workflow SQL read time from "
            "**2.059 ms** (`shared hit=293`) to **0.556 ms** combined across targeted indexed/GIN "
            "queries (`get_step_children_with_jobs.sql`, `get_workflow_steps_by_keys.sql`, "
            "`get_workflow_rollup_stats.sql`), and improved the integration 1,000-step DAG "
            "benchmark from **115.188s** (Step 5.1) to **100.594s** (Step 5.2).",
            "",
        ]
    )
    return "\n".join(lines)


def _write_artifacts(
    output_path: Path,
    markdown_path: Path,
    report: dict[str, Any],
) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_bytes(
        orjson.dumps(report, option=orjson.OPT_INDENT_2 | orjson.OPT_SORT_KEYS) + b"\n"
    )
    markdown_path.parent.mkdir(parents=True, exist_ok=True)
    markdown_path.write_text(_format_markdown(report), encoding="utf-8", newline="\n")


async def _run_worker_subproc(args: argparse.Namespace) -> None:
    ready_file = Path(str(args.ready_file))
    go_file = Path(str(args.go_file))
    queue = str(args.queue)

    worker = Worker(
        addr=str(args.addr),
        api_key=str(args.api_key),
        queues=[queue],
        concurrency=int(args.concurrency),
        lease_s=30,
        heartbeat_interval_s=10.0,
        wait_ms=5000,
        drain_timeout_s=10.0,
    )

    async def _noop(ctx: JobContext, job: ClaimedJob) -> dict[str, bool]:
        _ = (ctx, job)
        return {"ok": True}

    worker.handle(queue)(_noop)

    await asyncio.to_thread(ready_file.write_text, "ready", encoding="utf-8")
    for _ in range(4000):
        if await asyncio.to_thread(go_file.exists):
            break
        await asyncio.sleep(0.005)

    stop_event = asyncio.Event()
    with contextlib.suppress(KeyboardInterrupt, asyncio.CancelledError):
        await worker.run(stop_event=stop_event)


async def _run_suite(
    *,
    params: BenchParams,
    output_path: Path,
    markdown_path: Path,
    keep_data: bool,
    skip_k6: bool,
    host_info: tuple[str, str, int | None, float | None, str | None],
) -> None:
    settings = Settings()
    dsn = settings.database_url
    redis_url = settings.redis_url

    pg_ver, redis_ver = await _collect_db_and_redis_versions(dsn, redis_url)
    os_desc, cpu_model, physical_cores, ram_gb, docker_ver = host_info

    k6_runner: tuple[str, list[str]] | None = None
    k6_desc = "skipped (--skip-k6)"
    if not skip_k6:
        k6_runner, k6_desc = await _detect_k6_runner()

    api_host = "0.0.0.0" if (k6_runner is not None and k6_runner[0] == "docker") else "127.0.0.1"
    api_port = _free_port(api_host)
    grpc_port = _free_port("127.0.0.1")
    api_base_url = f"http://127.0.0.1:{api_port}"
    grpc_addr = f"127.0.0.1:{grpc_port}"

    env = _service_env(dsn=dsn, redis_url=redis_url, grpc_port=grpc_port)

    api_proc: asyncio.subprocess.Process | None = None
    dispatch_proc: asyncio.subprocess.Process | None = None
    poll_dispatch_proc: asyncio.subprocess.Process | None = None
    created_org_ids: list[UUID] = []

    try:
        print(f"Starting kiln-api on {api_base_url} and kiln-dispatch on {grpc_addr}...")
        api_proc = await _start_api(host=api_host, port=api_port, env=env)
        dispatch_proc = await _start_dispatcher(port=grpc_port, env=env)

        async with httpx.AsyncClient(base_url=api_base_url, timeout=30.0) as client:
            org_name = f"bench-{int(time.time())}"
            org_id, api_key = await _create_bench_org(client, org_name)
            created_org_ids.append(org_id)

        print("Running Workload A (single vs batch enqueue)...")
        workload_a = await _run_workload_a(api_base_url, api_key, params)

        print("Running Workload B (1 / 2 / 4 subprocess worker scaling)...")
        workload_b = await _run_workload_b(
            base_url=api_base_url,
            grpc_addr=grpc_addr,
            dsn=dsn,
            org_id=org_id,
            api_key=api_key,
            params=params,
        )

        print("Running Workload C (Mode 1: Redis wake-ups)...")
        pickup_redis = await _measure_pickup_mode(
            mode_name="redis_wakeup",
            base_url=api_base_url,
            grpc_addr=grpc_addr,
            dsn=dsn,
            org_id=org_id,
            api_key=api_key,
            queue="bench-pickup-redis",
            job_count=params.pickup_jobs,
        )

        await _terminate_proc(dispatch_proc)
        dispatch_proc = None

        dead_redis_port = _free_port("127.0.0.1")
        poll_grpc_port = _free_port("127.0.0.1")
        poll_env = _service_env(
            dsn=dsn,
            redis_url=f"redis://127.0.0.1:{dead_redis_port}/0",
            grpc_port=poll_grpc_port,
            claim_poll_interval_s=1.0,
        )
        print("Running Workload C (Mode 2: Polling fallback, unreachable Redis)...")
        poll_dispatch_proc = await _start_dispatcher(port=poll_grpc_port, env=poll_env)
        pickup_poll = await _measure_pickup_mode(
            mode_name="polling_fallback",
            base_url=api_base_url,
            grpc_addr=f"127.0.0.1:{poll_grpc_port}",
            dsn=dsn,
            org_id=org_id,
            api_key=api_key,
            queue="bench-pickup-poll",
            job_count=params.pickup_jobs,
        )
        await _terminate_proc(poll_dispatch_proc)
        poll_dispatch_proc = None

        if k6_runner is not None:
            k6_target_url = (
                f"http://host.docker.internal:{api_port}"
                if k6_runner[0] == "docker"
                else api_base_url
            )
            print(f"Running k6 single + batch ({k6_desc})...")
            k6_single = await _run_k6_case(
                k6_runner=k6_runner,
                base_url=k6_target_url,
                api_key=api_key,
                mode="single",
                vus=20,
                batch_size=1,
                duration_s=params.k6_duration_s,
            )
            k6_batch = await _run_k6_case(
                k6_runner=k6_runner,
                base_url=k6_target_url,
                api_key=api_key,
                mode="batch",
                vus=10,
                batch_size=50,
                duration_s=params.k6_duration_s,
            )
            k6_result: dict[str, Any] = {
                "status": "ran",
                "runner": k6_desc,
                "single": k6_single,
                "batch": k6_batch,
            }
        else:
            k6_result = {"status": "skipped", "reason": k6_desc}

        report: dict[str, Any] = {
            "generated_at": datetime.now(UTC).isoformat(),
            "environment": {
                "os": os_desc,
                "cpu_model": cpu_model,
                "physical_cores": physical_cores,
                "logical_cores": os.cpu_count(),
                "ram_gb": ram_gb,
                "python_version": platform.python_version(),
                "postgres_version": pg_ver,
                "redis_version": redis_ver,
                "docker_version": docker_ver,
            },
            "params": {
                "single_total": params.single_total,
                "single_concurrency": params.single_concurrency,
                "batch_size": params.batch_size,
                "batch_count": params.batch_count,
                "batch_concurrency": params.batch_concurrency,
                "scale_jobs": params.scale_jobs,
                "scale_concurrency": params.scale_concurrency,
                "pickup_jobs": params.pickup_jobs,
                "k6_duration_s": params.k6_duration_s,
            },
            "workload_a": workload_a,
            "workload_b": workload_b,
            "workload_c": {
                "redis_wakeup": pickup_redis,
                "polling_fallback": pickup_poll,
            },
            "k6": k6_result,
        }

        await asyncio.to_thread(_write_artifacts, output_path, markdown_path, report)
        print(f"Wrote benchmark JSON to {output_path} and Markdown to {markdown_path}")
    finally:
        await _terminate_proc(poll_dispatch_proc)
        await _terminate_proc(dispatch_proc)
        await _terminate_proc(api_proc)

        if created_org_ids and not keep_data:
            conn = await asyncpg.connect(dsn)
            try:
                for oid in created_org_ids:
                    await conn.execute("DELETE FROM orgs WHERE id = $1", oid)
                leftover = int(
                    await conn.fetchval(
                        "SELECT count(*) FROM orgs WHERE id = ANY($1::uuid[])",
                        created_org_ids,
                    )
                    or 0
                )
                if leftover != 0:
                    raise RuntimeError(f"Failed to clean up benchmark orgs: {created_org_ids}")
                print(f"Cleaned up {len(created_org_ids)} temporary benchmark org(s).")
            finally:
                await conn.close()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run Kiln single-host benchmark suite.")
    parser.add_argument("--quick", action="store_true", help="Run a shorter smoke benchmark.")
    parser.add_argument(
        "--output",
        default=str(_REPO_ROOT / "benchmarks" / "results.json"),
        help="Structured JSON output path.",
    )
    parser.add_argument(
        "--markdown",
        default=str(_REPO_ROOT / "docs" / "BENCHMARKS.md"),
        help="Markdown report output path.",
    )
    parser.add_argument("--keep-data", action="store_true", help="Retain temporary benchmark org.")
    parser.add_argument("--skip-k6", action="store_true", help="Skip k6 verification.")

    # Internal subprocess worker flags
    parser.add_argument("--worker-subproc", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--addr", default="", help=argparse.SUPPRESS)
    parser.add_argument("--api-key", default="", help=argparse.SUPPRESS)
    parser.add_argument("--queue", default="", help=argparse.SUPPRESS)
    parser.add_argument("--concurrency", type=int, default=8, help=argparse.SUPPRESS)
    parser.add_argument("--ready-file", default="", help=argparse.SUPPRESS)
    parser.add_argument("--go-file", default="", help=argparse.SUPPRESS)

    args = parser.parse_args(argv)
    if args.worker_subproc:
        asyncio.run(_run_worker_subproc(args))
        return 0

    params = (
        BenchParams(
            single_total=400,
            single_concurrency=20,
            batch_size=50,
            batch_count=40,
            batch_concurrency=10,
            scale_jobs=300,
            scale_concurrency=8,
            pickup_jobs=15,
            k6_duration_s=5,
        )
        if args.quick
        else BenchParams(
            single_total=2000,
            single_concurrency=20,
            batch_size=50,
            batch_count=200,
            batch_concurrency=10,
            scale_jobs=1200,
            scale_concurrency=8,
            pickup_jobs=40,
            k6_duration_s=15,
        )
    )

    host_info = _collect_sync_host_info()
    asyncio.run(
        _run_suite(
            params=params,
            output_path=Path(str(args.output)),
            markdown_path=Path(str(args.markdown)),
            keep_data=bool(args.keep_data),
            skip_k6=bool(args.skip_k6),
            host_info=host_info,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
