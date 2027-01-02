# Kiln

Multi-tenant distributed job queue and conditional DAG workflow engine in Python 3.12 on PostgreSQL 16 and Redis 7.

## System Overview

- **Storage & Schema:** `12` PostgreSQL 16 tables across `5` plain-SQL Alembic migrations (`0001_stage0`..`0005_stage4`), `86` raw `.sql` files in `kiln/store/sql/` (`77` tenant-scoped + `9` allowlisted system/lock/org queries enforced by `scripts/check_org_id_scoping.py`), zero ORM usage (`TID251`).
- **Control Plane (`kiln-api`, `:8000`):** FastAPI + `OrjsonResponse` (`uvicorn`) exposing `27` OpenAPI paths (`24` `/v1/*` + `/healthz`, `/readyz`, `/metrics`; `35` HTTP operations) with RFC 9457 errors, Argon2id (`asyncio.to_thread`) + SHA-256 `VerifiedKeyCache`, Redis Lua token-bucket rate limiting, per-org quotas, `usage_daily`, and `audit_logs`.
- **Execution Plane (`kiln-dispatch`, `:50051`, metrics `:9101`):** Async `grpc.aio` server (`6` RPCs: `Register`, `Claim`, bidirectional `Heartbeat`, `Complete`, `Fail`, `AckCancel`) with UUIDv7 `current_attempt_id` fencing, best-effort Redis `WakeupBus`, and inline DAG advancement (`< 50` children).
- **Scheduler HA (`kiln-scheduler`, metrics `:9102`):** PostgreSQL session advisory-lock leader election running lease reaping, due-job promotion, DST-aware cron scheduling (`fire_once`/`skip`), deferred DAG sweeps (`>= 50` children), and 7-day idempotency cleanup.
- **SDK & CLI:** Standalone [`kiln-sdk`](sdk/README.md) (`v0.3.0`, vendored protobuf stubs under `sdk/kiln_sdk/_proto/`) with `Client` (`enqueue`, `enqueue_batch`, workflows, crons), `Worker` (monotonic deadlines, `Permanent`, `Retry`, `AckCancel`), and [`kilnctl`](kiln/cli/main.py).
- **Observability & K8s:** `4` provisioned Grafana dashboards, `10` Prometheus alert rules, W3C `traceparent` propagation via `jobs.payload_meta`, non-root multi-stage [Dockerfile](Dockerfile) (`UID 10001`), and Helm chart ([deploy/k8s/README.md](deploy/k8s/README.md)).
- **Test Verification:** `160` unit, integration, and chaos tests passing with `0` warnings and `> 100 ms` asyncio event-loop blocking detection enabled.

## Measured Performance Baseline (Single-Host)

Captured via [`benchmarks/bench_kiln.py`](benchmarks/bench_kiln.py) and Docker `grafana/k6` on a single laptop host (`AMD Ryzen 7 7435HS`, `15.82 GB` RAM, Windows 11, PostgreSQL 16 + Redis 7 in Docker). Treat these as reproducible local baselines, not cluster ceilings (see [`docs/BENCHMARKS.md`](docs/BENCHMARKS.md)):

| Workload | Configuration | Measured Throughput | Latency (p50 / p95 / p99) | Notes |
| --- | --- | --- | --- | --- |
| API Single Enqueue | Python `httpx`, `c=20`, `2,000` jobs | **128.53 jobs/s** | `147.51 / 190.26 / 366.79 ms` | `0` errors |
| API Batch Enqueue (`50`) | Python `httpx`, `c=10`, `10,000` jobs | **3,911.94 jobs/s** | `119.67 / 174.19 / 192.40 ms` | `0` errors (`k6`: **3,488.32 jobs/s**) |
| Redis Wake-Up Pickup | `40` sequential jobs, `1` worker | — | **9.91 ms** claim p50 (`106.88 ms` E2E p50) | p95 `1,012.40 ms` (pub/sub miss window fallback) |
| Polling Fallback Pickup | `40` sequential jobs, unreachable Redis | — | **1,503.28 ms** claim p50 | `1.0s` poll + connect timeout bound |
| Worker Scaling (`1 / 2 / 4`) | `1,200` no-op jobs/run, `c=8`/worker | **17.40 / 17.55 / 16.80 jobs/s** | claim-to-complete p50 `217 / 405 / 822 ms` | Single-org `usage_daily` row-lock & DB commit ceiling |
| Incremental DAG Reads | `1,000`-step mesh (`EXPLAIN ANALYZE`) | **0.556 ms** combined SQL read | vs. **2.059 ms** full-workflow scan | `1,000`-step DAG test `115.188s -> 100.594s` ([`docs/EXPLAIN_PLANS.md`](docs/EXPLAIN_PLANS.md)) |

## Quick Start

```bash
cp .env.example .env                    # PowerShell: Copy-Item .env.example .env
make install
make proto                              # compiles protobuf stubs + syncs sdk/kiln_sdk/_proto/
make up                                 # Postgres 16, Redis 7, OTel, Prometheus, Grafana (:3000)
make migrate                            # applies 0001_stage0 .. 0005_stage4

# Start services in separate terminals:
make run                                # REST API on :8000
make run-dispatch                       # gRPC Dispatcher on :50051 (metrics :9101)
make run-scheduler                      # HA Scheduler (metrics :9102)
```

Verify locally:

```bash
uv run --no-sync python scripts/check_org_id_scoping.py
make lint
make test
make helm-lint
```

### `kilnctl` CLI & `kiln-sdk` Examples

```bash
export KILN_API_KEY="kiln_<prefix>_<secret>"

uv run kilnctl queues create emails --max-concurrency 16 --retry-base-s 2 --retry-cap-s 600
uv run kilnctl jobs enqueue emails '{"to":"user@example.com"}' --idempotency-key welcome-1
uv run kilnctl wf submit workflow.json
uv run kilnctl wf get <workflow_id> --watch
uv run kilnctl crons create nightly-etl etl "0 2 * * *" '{"full":true}' --timezone Asia/Kolkata
```

```python
import asyncio
from kiln_sdk import ClaimedJob, Client, JobContext, Permanent, Retry, Worker

async def demo() -> None:
    async with Client("http://localhost:8000", "kiln_...") as client:
        batch = await client.enqueue_batch([{"queue": "emails", "payload": {"to": "a@b.com"}}])
        wf = await client.submit_workflow({"name": "pipe", "steps": [{"key": "a", "queue": "emails"}]})
        print(batch["enqueued_count"], wf["id"])

worker = Worker(addr="127.0.0.1:50051", api_key="kiln_...", queues=["emails"], concurrency=16)

@worker.handle("emails")
async def handle(ctx: JobContext, job: ClaimedJob) -> dict[str, str]:
    if "to" not in job.payload:
        raise Permanent("missing recipient")
    if job.payload.get("throttle"):
        raise Retry("rate limited upstream", after=5)
    return {"sent": str(job.payload["to"])}
```

## Documentation Index

- **Guides & Contracts:**
  - [System Architecture & Schema Map](docs/ARCHITECTURE.md)
  - [Behavioral Semantics & Delivery Guarantees](docs/SEMANTICS.md)
  - [RBAC & Multi-Tenant Truth Table](docs/RBAC.md)
  - [Comparison: Kiln vs. Celery, Temporal, RQ/Dramatiq/arq, Airflow](docs/COMPARISON.md)
  - [Benchmarks & Single-Host Baseline Report](docs/BENCHMARKS.md) (`benchmarks/README.md`: [benchmarks/README.md](benchmarks/README.md))
  - [PostgreSQL `EXPLAIN (ANALYZE, BUFFERS)` Hot-Path Plans](docs/EXPLAIN_PLANS.md)
  - [Kubernetes & Helm Deployment Guide](deploy/k8s/README.md)
  - [Python SDK Guide](sdk/README.md)
  - [Portfolio Pack (Demo Script, Blog Outline, OSS PR Checklist)](docs/PORTFOLIO_PACK.md)
  - [Changelog (`v1.0.0`)](CHANGELOG.md) & [Release Checklist](docs/RELEASE_CHECKLIST.md)
- **Architecture Decision Records (`ADR-001` – `ADR-008`):**
  - [ADR-001: Python 3.12 + Raw `asyncpg` SQL Without an ORM](docs/adr/ADR-001-python-asyncpg-no-orm.md)
  - [ADR-002: Raw SQL Files in `kiln/store/sql/` and Plain-SQL Alembic Migrations](docs/adr/ADR-002-raw-sql-asyncpg-and-plain-migrations.md)
  - [ADR-003: Dual Control/Data Plane (FastAPI REST + `grpc.aio`) and Best-Effort Redis Wake-Up Bus](docs/adr/ADR-003-dual-plane-rest-grpc-and-wakeup-bus.md)
  - [ADR-004: Lease-Based Execution and Fencing Tokens](docs/adr/ADR-004-leases-and-fencing-tokens.md)
  - [ADR-005: At-Least-Once Delivery, Retries, Idempotency, and DLQ](docs/adr/ADR-005-at-least-once-retries-idempotency-dlq.md)
  - [ADR-006: Advisory-Lock Leader Election for Scheduler Failover](docs/adr/ADR-006-advisory-lock-leader-election.md)
  - [ADR-007: Inline vs. Scheduler DAG Workflow Advancement](docs/adr/ADR-007-dag-advancement-inline-vs-scheduler.md)
  - [ADR-008: Multi-Tenancy Isolation, Rate Limits, and Observability](docs/adr/ADR-008-multitenancy-rate-limits-observability.md)

## Current Limitations & Release Status

- **`kiln-sdk` publishing:** `kiln_sdk-0.3.0-py3-none-any.whl` is built and standalone-verified locally with vendored `_proto/` stubs; TestPyPI upload and release tagging (`v1.0.0`) remain pending (see [Changelog](CHANGELOG.md) and [Release Checklist](docs/RELEASE_CHECKLIST.md)). Until published, [`kiln/cli/__init__.py`](kiln/cli/__init__.py) adds the repo's `sdk/` directory onto `sys.path`.
- **Single-host benchmark caveats:** Concurrent worker completions contend on `(org_id, day)` rows in `usage_daily` on a single Postgres instance (`docs/BENCHMARKS.md`).
- **Transport defaults:** Local Quickstart uses plaintext HTTP (`:8000`) and insecure gRPC (`:50051`); production clusters should terminate TLS via Ingress / mTLS or L7 mesh ([`deploy/k8s/README.md`](deploy/k8s/README.md)).
