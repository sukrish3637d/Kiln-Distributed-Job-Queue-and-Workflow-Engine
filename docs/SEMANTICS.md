# Kiln Behavioral Semantics & Guarantees

This document specifies Kiln's runtime contracts across delivery, leasing, retries, idempotency, cancellation, scheduling, DAG workflows, and multi-tenancy.

## 1. Delivery & Completion Guarantee

- **Execution:** **At-least-once.** If a worker crashes after performing an external side effect (sending an email, charging a card) but before `Complete` commits, lease expiration re-schedules or dead-letters the job, and a subsequent attempt may execute the handler again. Handlers calling external systems MUST forward deterministic keys such as `job.job_id` as upstream idempotency keys.
- **Recorded completion:** **At-most-once.** `Complete`, `Fail`, and `AckCancel` fence updates against `(org_id, id, current_attempt_id, worker_id, status = 'running')`, preventing a returning stalled worker ("zombie attempt") from overwriting a completed or reassigned job.

## 2. Job State Machine

Defined in [`kiln/queue/state.py`](../kiln/queue/state.py) (`JobStatus`, `TRANSITIONS`):

```text
  [blocked] -------> [pending] -------> [running] -------> [succeeded]  (terminal)
      |                  |                  |   \
      |                  |                  |    +-------> [cancelled]  (terminal)
      v                  v                  v
  [cancelled]        [cancelled]        [scheduled] -----> [pending]
                                            |                  ^
                                            +--> [cancelled]   |
                                            |                  |
  (from running once exhausted) ------> [dead] ----------------+  (DLQ :retry)
```

Every write path asserts legal transitions via `assert_transition(current, target)`. Terminal statuses are `{succeeded, dead, cancelled}` (only `dead -> pending` is permitted via `POST /v1/jobs/{job_id}:retry`, which resets `jobs.attempts = 0` while keeping monotonic `job_attempts.attempt_no`).

## 3. Leases, Heartbeats, and Fencing

- **Defaults:** `KILN_DEFAULT_LEASE_S = 30` (min `5s`, max `3600s`), SDK heartbeat interval default `10.0s` (`0 < heartbeat_interval_s < lease_s`).
- **Authoritative clocks:**
  - PostgreSQL `now()` sets `jobs.lease_expires_at`, `jobs.run_at`, `job_attempts.started_at`, `finished_at`, and integer `duration_ms`.
  - Worker SDK `JobContext.remaining_s` tracks local `time.monotonic()` deadlines initialized from `lease_s` / `timeout_s` and extended only when `HeartbeatResponse.accepted=True`; worker wall-clock (`time.time()`) skew never triggers false cancellations.
- **Stale rejection:** If `Heartbeat`, `Complete`, or `Fail` matches zero rows, the dispatcher returns `accepted=False, stale=True`. `Worker` cancels the in-flight task with `cancel_reason="lease_lost"` and never loops infinitely retrying stale RPCs.

## 4. Retries, Backoff & Dead-Letter Queue (DLQ)

- **Default formula (`kiln/queue/retry.py`):** Full-jitter exponential backoff `uniform(0.0, min(cap_s, base_s * 2**min(attempt - 1, 60)))` with module defaults `base_s = 2.0`, `cap_s = 600.0` (overridable per queue and per job, enforcing `cap_s >= base_s`).
- **Worker exception contracts (`sdk/kiln_sdk/exceptions.py`):**
  - Unhandled exception -> `Fail(..., retryable=True)`; retries if `attempts < max_attempts`, else moves to `dead` + DLQ.
  - `Permanent(msg)` -> `Fail(..., retryable=False)`; skips remaining attempts and moves straight to `dead` + `dead_letters`.
  - `Retry(msg, after=...)` -> `Fail(..., retryable=True, retry_after_s=min(2_147_483_647, math.ceil(after)))`; sub-second fractional values round up cleanly to `>= 1s`.
- **DLQ lifecycle (`dead_letters`):** Upserted on `job_id` when a job dies (clearing `retried_at`/`discarded_at`). `POST /v1/jobs/{job_id}:retry` transitions `dead -> pending`, resets `jobs.attempts = 0`, and preserves continuous monotonic `job_attempts.attempt_no = COALESCE(MAX(attempt_no), 0) + 1`. `POST /v1/dlq/{job_id}:discard` permanently retires the active DLQ entry (`409` if already retried/discarded).

## 5. Idempotency Keys

- Enforced by partial unique index `jobs_idem_idx` (`UNIQUE (org_id, idempotency_key) WHERE idempotency_key IS NOT NULL`) with `ON CONFLICT DO NOTHING` + select-on-miss.
- **Single enqueue (`POST /v1/jobs`):** Replays return HTTP `200 OK` with header `Kiln-Idempotent-Replay: true` and emit no duplicate wake-up.
- **Batch enqueue (`POST /v1/jobs:batch`):** Up to `500` items; deduplicates keys intra-batch, against existing rows, and under concurrent batch races (`201` if any new job was inserted, `200` if 100% replayed).
- **Quota boundary exemption:** Pre-existing idempotent keys are resolved before quota enforcement so client retries succeed even at 100% daily/active quota utilization and do not double-count `usage_daily.jobs_enqueued`.
- **Expiration:** `kiln-scheduler` clears `idempotency_key = NULL` on terminal jobs whose `finished_at` exceeds `KILN_IDEM_RETENTION_DAYS` (`7` days default), allowing future reuse while keeping active/recent history intact.

## 6. Cancellation

- **Control plane (`POST /v1/jobs/{job_id}:cancel`):**
  - `scheduled`, `blocked`, or `pending` -> immediately `cancelled`.
  - `running` -> sets `cancel_requested = TRUE`; surfaced on the worker's next `HeartbeatResponse`.
  - Already terminal -> `409 Conflict`.
- **Worker cooperative cancellation:** On `cancel_requested=True`, `Worker` sets `ctx.cancelled` (`cancel_reason="cancel_requested"`). Upon handler return/cancellation, `Worker` calls `AckCancel` (`RUNNING -> CANCELLED`, `outcome='cancelled'`).
- **Workflow cancel (`POST /v1/workflows/{workflow_id}:cancel`):** Cancels pending/blocked/scheduled workflow jobs immediately, marks running jobs `cancel_requested = TRUE`, marks workflow and non-terminal steps `cancelled`, and retries once on `DeadlockDetectedError`.

## 7. Queue Ordering, Pause & Priority Aging

- Priority range: `0..9` (higher number runs first), tie-broken FIFO by `(run_at ASC, id ASC)`.
- Optional `KILN_PRIORITY_AGING_MINUTES > 0` boosts effective ordering priority by `+1` per configured minute elapsed since `run_at`, capped at `9`, preventing low-priority starvation.
- Per-queue `paused=true` suppresses claiming without failing enqueue; `max_concurrency` caps concurrent `running` jobs across the org for that queue.

## 8. Cron Schedules & HA Leader Election

- Supports 5-field cron expressions and `@every <N><s|m|h|d>` validated with IANA `ZoneInfo` (`tzdata` bundled for Linux/Windows parity).
- **DST transitions:** Spring-forward gaps and fall-back folds resolve strictly to valid UTC instants strictly after `after_utc`.
- **Misfire policies:**
  - `fire_once` (default): fires once at the overdue `scheduled_at` and fast-forwards `next_run_at > now()` in bounded steps.
  - `skip`: skips occurrences older than the `60s` grace window (`now - scheduled_at > 60s`), advancing `next_run_at > now()`.
- **Exactly-one fire per slot:** Combines session advisory lock (`pg_try_advisory_lock`) HA leader failover, row-level `FOR UPDATE SKIP LOCKED`, and deterministic `idempotency_key = "cron:{cron_id}:{scheduled_at_utc_iso}"`.

## 9. DAG Workflows

- Limits (`kiln/workflow/validate.py`): `<= 5,000` steps per workflow, DAG depth `<= 100`, step payload `<= 256 KB`, acyclic topological validation at `POST /v1/workflows`.
- **Declarative conditions (`kiln/workflow/conditions.py`):** Evaluates JSON trees (`eq`, `ne`, `gt`, `gte`, `lt`, `lte`, `in`, `exists`, `not`, `and`, `or`) up to depth `16` referencing `$.<step_key>.result...` or `$.<step_key>.status` / `$.<step_key>.error`, using zero `eval()`/`exec()` execution.
- **Step resolution:** When all `depends_on` parents reach terminal step states (`succeeded`, `failed`, `skipped`, `cancelled`), any hard failure (`failed` or `cancelled` without `continue_on_failure=true`) cascades downstream skips and fails the workflow unless all remaining paths resolve; falsy conditions mark `workflow_steps.status = 'skipped'` and cancel the underlying blocked job (`blocked -> cancelled`, `cancel_requested=FALSE`).
- **Inline vs. deferred advancement:** Terminal step jobs trigger synchronous incremental advancement when dependent children `< 50`; fan-outs `>= 50` set `workflows.needs_advance = TRUE` for `kiln-scheduler` (`0.5s` sweep).

## 10. Multi-Tenancy, RBAC & Redis Degradation

- Roles: `BOOTSTRAP` (`X-Bootstrap-Token`), `ADMIN`, `DEVELOPER`, `VIEWER`. Complete endpoint matrix: [`docs/RBAC.md`](./RBAC.md).
- Cross-tenant resource lookups/mutations return **`404 Not Found`** (never `403 Forbidden`).
- Rate-limit exhaustion returns `429 Too Many Requests` (`https://kiln.dev/problems/rate-limit-exceeded`) with `Retry-After`, `X-RateLimit-Limit`, `X-RateLimit-Remaining`; quota exhaustion returns `429` (`https://kiln.dev/problems/quota-exceeded`).
- Under Redis outage, `RateLimiter` falls back to per-process monotonic token buckets (`rate_limit_local_fallback=true`) and `WakeupBus` falls back cleanly to DB polling (`KILN_CLAIM_POLL_INTERVAL_S=1.0`).

## 11. Explicit Non-Goals

- Not an exactly-once side-effect coordinator across un-idempotent external HTTP/SQL calls.
- Not a high-throughput append-only streaming log / event bus (use Kafka / Redpanda for multi-hundred-MB/s event streams).
- Not a sandboxed multi-tenant untrusted code runner (handlers run in user worker processes).
- Not a multi-region active-active Raft state machine (single primary PostgreSQL 16 region per cluster).
