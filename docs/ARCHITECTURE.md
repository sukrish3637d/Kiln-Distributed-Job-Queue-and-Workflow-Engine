# Kiln System Architecture

Kiln is a multi-tenant distributed job queue and DAG workflow engine written in Python 3.12 on PostgreSQL 16 (source of truth) and Redis 7 (best-effort wake-ups and atomic token-bucket rate limits).

## High-Level Topology

```text
  Operators / Producers                     Worker Fleet (kiln_sdk.Worker)
   - kilnctl CLI                             - asyncio.Semaphore concurrency
   - kiln_sdk.Client (HTTPX/orjson)          - local monotonic lease deadlines
   - curl / k6 / external apps               - bidi Heartbeat + AckCancel
            |                                          |
            | HTTP/JSON (:8000)                        | gRPC / HTTP2 (:50051)
            v                                          v
  +-------------------+                      +-------------------+
  |     kiln-api      |                      |   kiln-dispatch   |
  | FastAPI + uvicorn |                      |  grpc.aio server  |
  | - /v1/* + /metrics|                      |  - :9101 /metrics |
  +----+---------+----+                      +----+---------+----+
       |         |                                |         |
       |         +---------------+----------------+         |
       |                         |                          |
       v                         v                          v
  +---------+             +--------------+           +---------------+
  | Redis 7 |<----------->| PostgreSQL 16|<--------->| kiln-scheduler|
  | - PubSub|  post-commit| 12 tables    |  session  | - :9102/metric|
  |   wake  |   notifications| 86 SQL files|  advisory| - reaper      |
  | - Lua RB|             | SKIP LOCKED  |  lock HA  | - promote/cron|
  +---------+             +--------------+           | - DAG / clean |
                                                     +---------------+
            \                    |                    /
             \---- Prometheus (:9090, alerts.yml) ---/
             \---- OTel Collector (:4317/:4318) ----/---> Grafana (:3000, 4 dashboards)
```

## Component Boundaries & Data Flow

### 1. Control Plane (`kiln-api`, `:8000`)
Implemented in [`kiln/api/app.py`](../kiln/api/app.py) (`create_app()` factory using `OrjsonResponse`):
- **Endpoints:** `27` OpenAPI paths (`24` under `/v1`, plus `/healthz`, `/readyz`, `/metrics`; `35` HTTP operations total). See [`docs/RBAC.md`](./RBAC.md).
- **Auth & caching:** `Authorization: Bearer kiln_<prefix>_<secret>` is parsed (`kiln/auth/keys.py`), looked up by SHA-256 token digest in `VerifiedKeyCache` (`ttl_s=30.0`, `max_size=4096`), verified off-loop via Argon2id (`asyncio.to_thread()` in `kiln/auth/hashing.py`) on cache miss, and immediately evicted locally upon `DELETE /v1/api-keys/{key_id}`. Writes to `api_keys.last_used_at` are throttled (`60s` interval).
- **Rate limits & quotas:** Authenticated routes check per-org Redis Lua token-bucket limits (`kiln/queue/ratelimit.py` reading `redis.call('TIME')`, degrading to an in-process token bucket on Redis failure) and PostgreSQL quota counts in `orgs` before writing work.
- **Ingestion:** `POST /v1/jobs` and `POST /v1/jobs:batch` (`<= 500` items, per-job `<= 256 KB`, batch `<= 10 MB`) atomically persist jobs, update `usage_daily.jobs_enqueued`, append `audit_logs`, and publish deduplicated post-commit wake-up hints via `WakeupBus`.

### 2. Data Plane (`kiln-dispatch`, `:50051`, metrics `:9101`)
Implemented in [`kiln/dispatch/server.py`](../kiln/dispatch/server.py) and `kiln/dispatch/servicer.py`:
- **6 Protobuf RPCs (`proto/kiln/v1/dispatcher.proto`):** `Register`, `Claim`, bidirectional streaming `Heartbeat`, `Complete`, `Fail`, and `AckCancel`.
- **Job Claiming:** `Claim` invokes `JobRepository.claim_jobs()` (`kiln/store/sql/claim_jobs.sql` fast path or sorted queue lock `FOR UPDATE` + `count_running_in_queue.sql` when queues are paused or concurrency-capped; optional waiting-age priority boost via `claim_jobs_aged.sql` when `KILN_PRIORITY_AGING_MINUTES > 0`). If no runnable jobs match and `wait_ms > 0`, `Claim` waits on `WakeupBus.wait_for_wake(org_id, queues, wait_interval)` capped at `KILN_CLAIM_POLL_INTERVAL_S` (`1.0s`).
- **Inline DAG advancement:** On terminal completion/failure/cancellation of a workflow step job, `on_workflow_job_terminal()` promotes eligible downstream steps synchronously when child fan-out `< 50` (`SYNC_DAG_ADVANCE_CHILD_LIMIT`), or sets `workflows.needs_advance = TRUE` for `kiln-scheduler` when `>= 50`.

### 3. HA Maintenance Plane (`kiln-scheduler`, metrics `:9102`)
Implemented in [`kiln/scheduler/runner.py`](../kiln/scheduler/runner.py) and `kiln/scheduler/`:
- **Active/Standby Leader Election (`leader.py`):** Holds `pg_try_advisory_lock(hashtext(KILN_LEADER_LOCK_KEY))` on a dedicated `asyncpg.connect()` session outside the pool (`KILN_LEADER_RETRY_INTERVAL_S=2.0`). Must connect directly or via a **session-mode** pooler (never transaction-mode PgBouncer).
- **5 Concurrent Leader Loops:**
  1. `reap_expired_leases` (`5.0s`, batch `1000`): Transitions expired `running` jobs to `scheduled` (with jittered backoff) or `dead` + `dead_letters`, closes pre-update `p.attempt_id` rows (`outcome='lease_expired'`), updates `usage_daily`, and hooks terminal workflow advancement.
  2. `promote_due_jobs` (`1.0s`, batch `1000`): Transitions `scheduled -> pending` when `run_at <= now()` and publishes post-commit wake-ups.
  3. `fire_due_crons` (`1.0s`, batch `100`): Computes DST-aware next runs (`croniter` + `ZoneInfo`), skips or fires misfires once idempotently (`cron:{cron_id}:{scheduled_iso}`), and enqueues runnable jobs.
  4. `advance_pending_workflows` (`0.5s`, batch `50`): Completes deferred `needs_advance = TRUE` DAG evaluations.
  5. `cleanup_expired_idempotency_keys` (`3600.0s`, retention `7` days, batch `1000`): Nulls stale `idempotency_key` values on terminal jobs (`jobs_idem_cleanup_idx`).

### 4. Client SDK & CLI (`sdk/kiln_sdk/`, `kiln/cli/`)
- `kiln-sdk` (`0.3.0`) bundles vendored protobuf stubs under `sdk/kiln_sdk/_proto/` (`scripts/sync_sdk_proto.py`) so `Worker`, `Client`, `Permanent`, `Retry`, and `KilnAPIError` work cleanly standalone without server imports.
- `kilnctl` (`kiln/cli/main.py`) wraps `Client` with `jobs`, `queues`, `dlq`, `workers`, `wf`, and `crons` command groups.

## Database Schema & Index Map

All `12` tables reside in PostgreSQL 16 across `5` plain-SQL Alembic revisions (`0001_stage0` .. `0005_stage4`), managed by `86` SQL files in `kiln/store/sql/` (`77` `org_id`-scoped + `9` allowlisted system/lock/org-PK queries checked by [`scripts/check_org_id_scoping.py`](../scripts/check_org_id_scoping.py)):

| Group | Tables | Key Constraints & Partial / GIN Indexes |
| --- | --- | --- |
| Identity & Policy | `orgs`, `api_keys` | `orgs.name` unique; Stage 4 rate/quota columns alongside preserved legacy `quota_jobs_per_day` / `quota_concurrent`; `api_keys.prefix` unique; `api_keys_org_idx`, `api_keys_org_created_idx`. |
| Queue & Jobs | `queues`, `jobs`, `job_attempts`, `workers`, `dead_letters` | `queues` `UNIQUE (org_id, name)`; `jobs_claim_idx` `(org_id, queue, priority DESC, run_at, id) WHERE status='pending'`; `jobs_lease_idx` `(lease_expires_at) WHERE status='running'`; `jobs_scheduled_idx` `(run_at) WHERE status='scheduled'`; `jobs_idem_idx` unique `(org_id, idempotency_key) WHERE idempotency_key IS NOT NULL`; `jobs_running_queue_idx`; `jobs_idem_cleanup_idx`; `job_attempts` `UNIQUE (job_id, attempt_no)`; `dead_letters_active_idx` partial index `(org_id, queue, dead_at DESC) WHERE retried_at IS NULL AND discarded_at IS NULL`. |
| Scheduling & DAGs | `workflows`, `workflow_steps`, `cron_jobs` | `workflows_org_created_idx`; `workflows_advance_idx` `WHERE needs_advance = TRUE`; `workflow_steps` PK `(workflow_id, step_key)`; GIN index `steps_deps_gin_idx` ON `(depends_on)`; `steps_job_idx`; `cron_jobs_due_idx` `WHERE enabled = TRUE`. |
| Metering & Audit | `usage_daily`, `audit_logs` | `usage_daily` PK `(org_id, day)` atomic counters; `audit_logs_org_created_idx`, `audit_logs_org_action_idx`. |

## Lock Ordering & Deadlock Avoidance

Consistent lock acquisition prevents circular waits under concurrent load:
1. **Queue admission locks (`JobRepository.claim_jobs`):** Locks active `queues` rows in **sorted `(name)` order** (`FOR UPDATE`) before counting running jobs, eliminating A/B queue lock inversions.
2. **Write transactions (`jobs -> workflows -> usage_daily -> audit_logs`):** Terminal RPCs (`Complete`, `Fail`, `AckCancel`), reaper sweeps, and batch enqueues lock `jobs` rows before updating parent `workflows`, incrementing `usage_daily`, and inserting `audit_logs`.
3. **Workflow cancellation retry:** Because `cancel_workflow()` locks `workflows -> jobs` in the reverse direction of inline completion (`jobs -> workflows`), `WorkflowRepository.cancel_workflow()` catches `asyncpg.DeadlockDetectedError` and retries once cleanly.

## Observability & Deployment Topology

- **Metrics & lag:** Low-cardinality Prometheus metrics (`kiln_http_*`, `kiln_grpc_*`, `kiln_jobs_*`, `kiln_scheduler_*`, `kiln_event_loop_lag_seconds`, never `org_id`/`job_id` in labels) exposed on API `/metrics`, dispatch `:9101/metrics`, and scheduler `:9102/metrics`.
- **Logs & traces:** Secret-redacting `structlog` JSON logs auto-correlate `trace_id`/`span_id`; W3C `traceparent`/`tracestate` flows across `kiln-api` -> `jobs.payload_meta` -> `kiln-dispatch` -> `kiln_sdk.Worker` when `KILN_OTEL_ENABLED=true`.
- **Dashboards & alerts:** `deploy/compose/grafana/provisioning/dashboards/json/` (`4` dashboards) and `deploy/compose/prometheus/alerts.yml` (`10` alert rules).
- **Local vs. Production:** Docker Compose ([`deploy/compose/docker-compose.yml`](../deploy/compose/docker-compose.yml)) boots Postgres, Redis, OTel Collector, Prometheus, and Grafana locally; Kubernetes installs via Helm chart ([`deploy/k8s/README.md`](../deploy/k8s/README.md)) using non-root UID `10001` multi-stage images ([`Dockerfile`](../Dockerfile)), pre-install Alembic migration hooks, HPAs, PDBs, headless gRPC Services, `NetworkPolicy`, and `ServiceMonitor` CRDs.

## Measured Bottlenecks & Operational Limits

1. **Single-host `usage_daily` & commit serialization (`docs/BENCHMARKS.md`):** While batch enqueue reached **3,911.94 jobs/s** (`3,488.32 jobs/s` under `k6`), scaling `1 / 2 / 4` worker subprocesses on one laptop host plateaued flat at **17.40 / 17.55 / 16.80 jobs/s** as `claim_to_complete` p50 doubled per added worker (`217.45 -> 405.39 -> 821.80 ms`). Every individual job `Complete` commits synchronously against `jobs` and contends on the single `(org_id, day)` `usage_daily` row lock inside a co-located Docker Postgres instance.
2. **1,000-step DAG wall time vs. SQL reads (`docs/EXPLAIN_PLANS.md`):** Incremental traversal cut per-completion workflow SQL read time from **2.059 ms** (`shared hit=293`) to **0.556 ms** (`shared hit=47` / `read=1`), improving the 1,000-step integration benchmark from **115.188s** (Step 5.1) to **100.594s** (Step 5.2), with remaining time dominated by per-step gRPC `Claim`/`Complete` round trips across test workers rather than SQL DAG reads.
3. **Revoked API key propagation bound:** Local `VerifiedKeyCache` eviction is immediate on the handling API replica; peer replicas retain a `30s` (`KILN_AUTH_CACHE_TTL_S`) bounded staleness window unless an external invalidation bus is added.
4. **CLI SDK resolution:** [`kiln/cli/__init__.py`](../kiln/cli/__init__.py) prepends repo-local `sdk/` onto `sys.path` until `kiln-sdk` is published and consumed purely as a PyPI/TestPyPI package dependency.
