# Kiln

Distributed job queue and DAG workflow engine in Python 3.12 on PostgreSQL 16.

Stage 3 is complete: recurring cron schedules with IANA DST safety and `fire_once`/`skip` misfire policies, advisory-lock scheduler leader election & automatic failover, starvation-preventing priority aging, 7-day idempotency-key expiration, declarative DAG workflows with conditions/`continue_on_failure`/cancellation/hybrid inline-vs-scheduler advancement, `kiln-sdk` v0.3.0, and `kilnctl` v0.1 CLI.

## Architecture

- **`kiln-api`** (`:8000`): FastAPI control plane for org provisioning, Bearer API key auth (Argon2id offloaded off the event loop), job enqueue/list/cancel/retry/claim, queue policy management & stats, DLQ inspection/discard, worker listing, DAG workflows (`/v1/workflows`), and admin cron schedules (`/v1/crons`).
- **`kiln-dispatch`** (`:50051`): Async gRPC Dispatcher (`proto/kiln/v1/dispatcher.proto`) handling `Register`, `Claim` (respecting queue pause, `max_concurrency`, and optional priority aging), bidirectional streaming `Heartbeat`, `Complete`, `Fail` (with backoff/DLQ), and `AckCancel`, plus inline DAG advancement for `< 50` children.
- **`kiln-scheduler`**: High-availability background maintenance process elected via PostgreSQL session advisory locks, running concurrent `reap_expired_leases`, `promote_due_jobs`, `fire_due_crons`, `advance_pending_workflows` (wide DAGs `>= 50` children), and `cleanup_expired_idempotency_keys` (`> 7` days) with post-commit Redis wake-ups.
- **`kiln-sdk`** (`sdk/kiln_sdk/`, v0.3.0): Async Python `Worker` & HTTP `Client` (including workflow and cron management methods) with concurrency bounding (`asyncio.Semaphore`), monotonic local deadlines, cooperative cancellation (`AckCancel`), `Permanent`/`Retry` exceptions, automatic heartbeat streaming, and graceful shutdown draining.
- **`kilnctl`** (`kiln/cli/`, v0.1): Typer CLI for managing jobs, DLQ entries, queues, workers, DAG workflows (`wf`), and crons (`crons`).

## Prerequisites

- Python 3.12+ and [`uv`](https://docs.astral.sh/uv/)
- Docker & Docker Compose
- GNU `make`

## Quick Start

1. Create a local environment file from the template:

   ```bash
   cp .env.example .env
   ```

   *(On Windows PowerShell: `Copy-Item .env.example .env`)*

2. Install Python dependencies into `.venv`:

   ```bash
   make install
   ```

3. Generate protobuf / gRPC stubs into `kiln/v1/`:

   ```bash
   make proto
   ```

4. Start the local infrastructure stack (PostgreSQL 16, Redis 7, OpenTelemetry Collector, Prometheus, Grafana):

   ```bash
   make up
   ```

5. Apply database migrations (`0001_stage0` through `0004_stage3`):

   ```bash
   make migrate
   ```

6. Run the control plane, gRPC dispatcher, and scheduler (in separate terminals):

   ```bash
   make run
   make run-dispatch
   make run-scheduler
   ```

7. Run linting, strict type-checking, and the full test suite (unit, CLI, Stage 0–3 integration, 1,000-step DAG, concurrency, and worker-kill / scheduler-failover chaos):

   ```bash
   make lint
   make test
   ```

## `kilnctl` CLI Examples

```bash
export KILN_API_KEY="kiln_<prefix>_<secret>"

uv run kilnctl queues create emails --max-concurrency 16 --retry-base-s 2 --retry-cap-s 600
uv run kilnctl jobs enqueue emails '{"to":"user@example.com"}' --idempotency-key welcome-1
uv run kilnctl jobs list --queue emails --status pending
uv run kilnctl queues pause emails
uv run kilnctl queues resume emails
uv run kilnctl dlq list --queue emails
uv run kilnctl dlq retry <job_id>
uv run kilnctl workers ls --json

# DAG workflows
uv run kilnctl wf submit workflow.json
uv run kilnctl wf get <workflow_id> --watch
uv run kilnctl wf ls --status running
uv run kilnctl wf cancel <workflow_id>

# Admin cron schedules
uv run kilnctl crons create nightly-etl etl "0 2 * * *" '{"full":true}' --timezone Asia/Kolkata
uv run kilnctl crons ls --enabled
uv run kilnctl crons pause <cron_id>
uv run kilnctl crons resume <cron_id>
uv run kilnctl crons delete <cron_id>
```

## Minimal Client & Worker Example

```python
import asyncio
from kiln_sdk import ClaimedJob, Client, JobContext, Permanent, Retry, Worker


async def enqueue_example() -> None:
    async with Client("http://127.0.0.1:8000", "kiln_<prefix>_<secret>") as client:
        res = await client.enqueue(
            "emails",
            {"to": "user@example.com"},
            idempotency_key="welcome-1",
        )
        print(res.job["id"], "replayed=", res.replayed)


async def worker_example() -> None:
    worker = Worker(
        addr="127.0.0.1:50051",
        api_key="kiln_<prefix>_<secret>",
        queues=["emails"],
        concurrency=16,
        lease_s=30,
        heartbeat_interval_s=10.0,
    )

    @worker.handle("emails")
    async def send_email(ctx: JobContext, job: ClaimedJob) -> dict[str, bool]:
        if not job.payload.get("to"):
            raise Permanent("missing recipient")
        if job.attempts == 1 and job.payload.get("simulate_rate_limit"):
            raise Retry("rate limited", after=5)
        if ctx.cancelled.is_set():
            return {"skipped": True}
        return {"sent": True}

    await worker.run()


asyncio.run(enqueue_example())
```

## Architecture Decisions

- [ADR-001: Python 3.12 + Raw `asyncpg` SQL Without an ORM](docs/adr/ADR-001-python-asyncpg-no-orm.md)
- [ADR-004: Lease-Based Execution and Fencing Tokens](docs/adr/ADR-004-leases-and-fencing-tokens.md)
- [ADR-005: At-Least-Once Delivery, Retries, Idempotency, and DLQ](docs/adr/ADR-005-at-least-once-retries-idempotency-dlq.md)
- [ADR-006: Advisory-Lock Leader Election for Scheduler Failover](docs/adr/ADR-006-advisory-lock-leader-election.md)
- [ADR-007: Inline vs. Scheduler DAG Workflow Advancement](docs/adr/ADR-007-dag-advancement-inline-vs-scheduler.md)
