# Kiln

Distributed job queue and DAG workflow engine in Python 3.12 on PostgreSQL 16.

Stage 1 is complete: gRPC job dispatch with lease-based execution, UUIDv7 attempt fencing tokens, Redis pub/sub wake-ups with PostgreSQL polling fallback, an async lease reaper and due-job promoter, and the `kiln-sdk` async Worker SDK.

## Architecture

- **`kiln-api`** (`:8000`): FastAPI control plane for org provisioning, Bearer API key auth (Argon2id offloaded off the event loop), job enqueueing, inspection, and HTTP claim.
- **`kiln-dispatch`** (`:50051`): Async gRPC Dispatcher (`proto/kiln/v1/dispatcher.proto`) handling `Register`, `Claim` (with long-polling), bidirectional streaming `Heartbeat`, `Complete`, and `Fail`.
- **`kiln-scheduler`**: Background maintenance process running concurrent `reap_expired_leases` and `promote_due_jobs` sweeps with `FOR UPDATE SKIP LOCKED` and post-commit wake-ups.
- **`kiln-sdk`** (`sdk/kiln_sdk/`): Async Python Worker SDK with concurrency bounding (`asyncio.Semaphore`), monotonic local deadlines, cooperative cancellation, automatic heartbeat streaming, and graceful shutdown draining.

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

5. Apply database migrations (`0001_stage0` and `0002_stage1`):

   ```bash
   make migrate
   ```

6. Run the control plane, gRPC dispatcher, and scheduler (in separate terminals):

   ```bash
   make run
   make run-dispatch
   make run-scheduler
   ```

7. Run linting, strict type-checking, and the full test suite (unit, integration, concurrency, and hard-kill chaos):

   ```bash
   make lint
   make test
   ```

## Minimal Worker Example

```python
import asyncio
from kiln_sdk import ClaimedJob, JobContext, Worker


async def main() -> None:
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
        if ctx.cancelled.is_set():
            return {"skipped": True}
        return {"sent": True}

    await worker.run()


asyncio.run(main())
```

## Architecture Decisions

- [ADR-001: Python 3.12 + Raw `asyncpg` SQL Without an ORM](docs/adr/ADR-001-python-asyncpg-no-orm.md)
- [ADR-004: Lease-Based Execution and Fencing Tokens](docs/adr/ADR-004-leases-and-fencing-tokens.md)
