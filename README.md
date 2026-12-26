# Kiln

Distributed job queue and DAG workflow engine in Python 3.12 on PostgreSQL 16.

Stage 2 is complete: bounded full-jitter exponential backoff, `Permanent` and `Retry(after=...)` SDK exceptions, idempotent enqueue replay (`Kiln-Idempotent-Replay: true`), dead-letter queue inspection/retry/discard, end-to-end cancellation with `AckCancel`, per-queue pause/resume and concurrency caps, keyset cursor pagination, async HTTP `Client`, and `kilnctl` v0 CLI.

## Architecture

- **`kiln-api`** (`:8000`): FastAPI control plane for org provisioning, Bearer API key auth (Argon2id offloaded off the event loop), job enqueue/list/cancel/retry/claim, queue policy management & stats, DLQ inspection/discard, and worker listing.
- **`kiln-dispatch`** (`:50051`): Async gRPC Dispatcher (`proto/kiln/v1/dispatcher.proto`) handling `Register`, `Claim` (respecting queue pause & `max_concurrency`), bidirectional streaming `Heartbeat`, `Complete`, `Fail` (with backoff/DLQ), and `AckCancel`.
- **`kiln-scheduler`**: Background maintenance process running concurrent `reap_expired_leases` (with backoff scheduling and DLQ insertion) and `promote_due_jobs` sweeps with `FOR UPDATE SKIP LOCKED` and post-commit wake-ups.
- **`kiln-sdk`** (`sdk/kiln_sdk/`): Async Python `Worker` & HTTP `Client` with concurrency bounding (`asyncio.Semaphore`), monotonic local deadlines, cooperative cancellation (`AckCancel`), `Permanent`/`Retry` exceptions, automatic heartbeat streaming, and graceful shutdown draining.
- **`kilnctl`** (`kiln/cli/`): Typer CLI for managing jobs, DLQ entries, queues, and workers (`--base-url`, `--api-key`, `--json`).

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

5. Apply database migrations (`0001_stage0`, `0002_stage1`, `0003_stage2`):

   ```bash
   make migrate
   ```

6. Run the control plane, gRPC dispatcher, and scheduler (in separate terminals):

   ```bash
   make run
   make run-dispatch
   make run-scheduler
   ```

7. Run linting, strict type-checking, and the full test suite (unit, CLI, integration, concurrency, and hard-kill chaos):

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
