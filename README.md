# Kiln

Distributed job queue and DAG workflow engine in Python 3.12 on PostgreSQL 16.

Stage 4 is complete: multi-tenant RBAC truth table (`ADMIN`, `DEVELOPER`, `VIEWER`, `BOOTSTRAP`) with cross-tenant `404` isolation and CI static `org_id` SQL verification, SHA-256 `VerifiedKeyCache` with immediate revocation eviction, Redis Lua atomic token-bucket rate limiting with local graceful degradation, per-org resource quotas (`429 quota-exceeded`) and `usage_daily` rollups, metadata-safe cursor-paginated `audit_logs`, structured redacting JSON logs, low-cardinality Prometheus metrics (`/metrics`, dispatch `:9101`, scheduler `:9102`) + asyncio event-loop lag monitor, W3C OpenTelemetry trace propagation through `jobs.payload_meta`, 4 provisioned Grafana dashboards + 10 alert rules, and `kiln-sdk` TestPyPI packaging prep.

## Architecture

- **`kiln-api`** (`:8000`): FastAPI control plane for org provisioning, Bearer API key lifecycle & auth caching (`Argon2id` offloaded off-loop), Redis Lua rate limits, quotas, usage/audit inspection (`/v1/api-keys`, `/v1/org/usage`, `/v1/org/quotas`, `/v1/audit-logs`), jobs, queues, DLQ, workers, DAG workflows (`/v1/workflows`), admin crons (`/v1/crons`), and Prometheus `/metrics`.
- **`kiln-dispatch`** (`:50051`, metrics `:9101`): Async gRPC Dispatcher (`proto/kiln/v1/dispatcher.proto`) handling `Register`, `Claim` (queue pause, `max_concurrency`, optional priority aging), bidirectional streaming `Heartbeat`, `Complete`, `Fail`, and `AckCancel`, plus inline DAG advancement (`< 50` children) and OTel server instrumentation.
- **`kiln-scheduler`** (metrics `:9102`): High-availability background maintenance process elected via PostgreSQL session advisory locks, running concurrent `reap_expired_leases`, `promote_due_jobs`, `fire_due_crons`, `advance_pending_workflows` (`>= 50` children), and `cleanup_expired_idempotency_keys` (`> 7` days) loops with post-commit Redis wake-ups.
- **`kiln-sdk`** (`sdk/kiln_sdk/`, v0.3.0): Lightweight async Python `Worker` & HTTP `Client` with concurrency bounding (`asyncio.Semaphore`), monotonic local deadlines, cooperative cancellation (`AckCancel`), `Permanent`/`Retry` exceptions, automatic heartbeat streaming, graceful draining, and optional OTel context propagation. See [sdk/README.md](sdk/README.md).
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

4. Start the local infrastructure stack (PostgreSQL 16, Redis 7, OpenTelemetry Collector, Prometheus with alert rules, Grafana with 4 provisioned Kiln dashboards on `:3000`):

   ```bash
   make up
   ```

5. Apply database migrations (`0001_stage0` through `0005_stage4`):

   ```bash
   make migrate
   ```

6. Run the control plane, gRPC dispatcher, and scheduler (in separate terminals):

   ```bash
   make run
   make run-dispatch
   make run-scheduler
   ```

7. Run SQL isolation checks, linting, strict type-checking, SDK wheel build, and the full test suite:

   ```bash
   uv run --no-sync python scripts/check_org_id_scoping.py
   make lint
   make build-sdk
   make test
   ```

## Security, RBAC & Observability

- **RBAC & Tenant Isolation Matrix:** [docs/RBAC.md](docs/RBAC.md)
- **Grafana (`http://localhost:3000`, `admin`/`admin`):** Provisions 4 dashboards under folder `Kiln` (`Kiln Overview & SLOs`, `Kiln Dispatcher gRPC & Execution`, `Kiln Scheduler HA & Sweeps`, `Kiln Runtime & Redis Resilience`).
- **Prometheus (`http://localhost:9090`):** Scrapes `kiln-api` (`:8000/metrics`), `kiln-dispatch` (`:9101/metrics`), `kiln-scheduler` (`:9102/metrics`), and `otel-collector` (`:8889`), and evaluates rules in `deploy/compose/prometheus/alerts.yml`.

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

## Architecture Decisions

- [ADR-001: Python 3.12 + Raw `asyncpg` SQL Without an ORM](docs/adr/ADR-001-python-asyncpg-no-orm.md)
- [ADR-004: Lease-Based Execution and Fencing Tokens](docs/adr/ADR-004-leases-and-fencing-tokens.md)
- [ADR-005: At-Least-Once Delivery, Retries, Idempotency, and DLQ](docs/adr/ADR-005-at-least-once-retries-idempotency-dlq.md)
- [ADR-006: Advisory-Lock Leader Election for Scheduler Failover](docs/adr/ADR-006-advisory-lock-leader-election.md)
- [ADR-007: Inline vs. Scheduler DAG Workflow Advancement](docs/adr/ADR-007-dag-advancement-inline-vs-scheduler.md)
- [ADR-008: Multi-Tenancy Isolation, Rate Limits, and Observability](docs/adr/ADR-008-multitenancy-rate-limits-observability.md)
