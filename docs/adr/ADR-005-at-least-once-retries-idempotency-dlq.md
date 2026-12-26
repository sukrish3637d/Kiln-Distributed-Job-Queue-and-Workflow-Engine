# ADR-005: At-Least-Once Delivery, Retries, Idempotency, and DLQ

- **Status:** Accepted
- **Date:** 2026-12-26

## Context

With leased job execution and attempt fencing established in ADR-004, Stage 2 adds production failure-recovery and operational controls: retry scheduling without thundering herds, deduplicated enqueueing under client retries, dead-letter inspection and replay, cooperative cancellation acknowledgement, per-queue pause and concurrency limits, and a control-plane CLI (`kilnctl`).

## Decisions

1. **At-least-once execution with at-most-once recorded success:**
   - Kiln guarantees **at-least-once** handler execution and **at-most-once** recorded completion (`status = 'succeeded'`) via `current_attempt_id` fencing. External side effects remain the handler's responsibility to make idempotent, as a worker crash after external I/O and before `Complete` will legitimately re-run the job on another worker.

2. **Bounded AWS-style full-jitter exponential backoff (`kiln/queue/retry.py`):**
   - Both `Fail` and expired-lease reaping compute retry delays via `compute_backoff_s()`: `uniform(0.0, min(cap_s, base_s * 2**min(attempt - 1, 60)))` with defaults `base_s = 2.0` and `cap_s = 600.0` (configurable per queue and overridden per job).
   - Handler exceptions `Permanent` (`retryable=False`) and `Retry(after=...)` give callers explicit control: `Permanent` moves the job straight to `dead` + `dead_letters`, while `Retry(after=...)` passes `min(2_147_483_647, math.ceil(after))` as `retry_after_s` (`optional int32` on `FailRequest`) so fractional delays round up rather than truncating to `0`.

3. **Idempotent enqueueing via partial unique index + `ON CONFLICT DO NOTHING`:**
   - `jobs_idem_idx` (`UNIQUE (org_id, idempotency_key) WHERE idempotency_key IS NOT NULL`) is paired with `ON CONFLICT ... DO NOTHING` in `enqueue_job.sql` followed by `get_job_by_idempotency_key.sql` on zero rows returned.
   - This avoids subtransaction `SAVEPOINT` overhead and prevents duplicate-key collisions from aborting enclosing transactions. Replays return `200 OK` with `Kiln-Idempotent-Replay: true` and skip redundant Redis wake-ups.

4. **DLQ upsert and monotonic `job_attempts.attempt_no`:**
   - Moving a job to `dead` (from `Fail` or lease expiration) upserts `dead_letters` on `(job_id)` (`ON CONFLICT (job_id) DO UPDATE`), resetting `retried_at = NULL` and `discarded_at = NULL` so a job that dies again after a DLQ retry becomes active in the DLQ once more.
   - `POST /v1/jobs/{job_id}:retry` resets `jobs.attempts = 0` to grant a fresh `max_attempts` budget while `insert_job_attempt.sql` computes `COALESCE(MAX(attempt_no), 0) + 1` on `job_attempts`, preserving unbroken monotonic attempt history without violating `UNIQUE (job_id, attempt_no)`.

5. **Explicit `AckCancel` RPC for cooperative cancellation:**
   - Cancelling a `scheduled`, `blocked`, or `pending` job transitions it to `cancelled` immediately; cancelling a `running` job sets `cancel_requested = TRUE`, which is surfaced on the next `HeartbeatResponse`.
   - When the SDK cancels the handler (`ctx.cancel_reason == "cancel_requested"`), it sends the dedicated `AckCancel` RPC (`RUNNING -> CANCELLED`, `outcome = 'cancelled'`) rather than overloading `Fail`, preventing false retries or dead-lettering of cancelled work.

6. **Per-queue concurrency limits and pause policies:**
   - `JobRepository.claim_jobs()` checks `queues` policies first. When no requested queue is paused or concurrency-capped, it uses the single-query `claim_jobs.sql` fast path with zero extra row locks.
   - Otherwise, queues are locked in deterministic sorted order (`SELECT ... FROM queues ... FOR UPDATE`) and bounded against `count_running_in_queue.sql` (`jobs_running_queue_idx`). Because `queues.max_concurrency` and `queues.rate_limit_per_sec` were defined `NOT NULL DEFAULT 100` / `1000` in `0001_stage0`, `PATCH /v1/queues/{name}` with explicit `null` resets them to those DB defaults (`100` / `1000`).
