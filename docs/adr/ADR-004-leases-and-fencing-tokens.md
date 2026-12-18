# ADR-004: Lease-Based Execution and Fencing Tokens

- **Status:** Accepted
- **Date:** 2026-12-22

## Context

In a distributed job queue, workers crash, stall during garbage collection or network partitions, and occasionally wake up after their work has already been reassigned to another worker. Without explicit lease expiration and per-attempt fencing, a stalled "zombie" worker can overwrite the result of a healthy retry or leave a job stuck in `running` forever.

We chose PostgreSQL-backed leases with monotonic attempt fencing tokens over un-fenced visibility timeouts or an external coordination service (such as etcd or ZooKeeper).

### Trade-offs

Using a 30-second lease with 10-second heartbeats means a hard-killed worker's job waits up to ~30 seconds before reclamation, trading sub-second failover for low write amplification on PostgreSQL and far fewer false-positive expirations during transient network jitter. Keeping lease authority strictly inside PostgreSQL avoids operating a second consensus system alongside the job store.

## Decisions

1. **Lease & heartbeat defaults with a single authoritative clock:**
   - Default lease duration is `30s` (`KILN_DEFAULT_LEASE_S=30`) and default worker heartbeat interval is `10s`.
   - PostgreSQL `now()` is the sole authoritative clock for lease expiration, promotion, and attempt `duration_ms` calculation.
   - Workers track local lease and timeout deadlines strictly via `time.monotonic()` (refreshed from `lease_s` on accepted heartbeats) and never subtract worker wall-clock `time.time()` from server timestamps.

2. **UUIDv7 `current_attempt_id` fencing tokens:**
   - Every `Claim` assigns a fresh UUIDv7 `current_attempt_id` via `unnest($5::uuid[]) WITH ORDINALITY` and inserts a matching row into `job_attempts` in the same transaction.
   - `Heartbeat`, `Complete`, and `Fail` all fence their `UPDATE jobs` predicate on `(org_id, id, current_attempt_id, worker_id, status = 'running')`. If zero rows match, the dispatcher returns `accepted=False, stale=True` (`not_found` or `stale_attempt`) and the SDK aborts the zombie task without retrying locally.

3. **Append-only `job_attempts` and pre-update CTE capture:**
   - Each execution attempt is recorded in `job_attempts` with `(id, org_id, job_id, attempt_no, worker_id, started_at, finished_at, outcome, error, duration_ms)`.
   - Because reaping clears `jobs.current_attempt_id = NULL`, `kiln/store/sql/reap_expired_leases.sql` captures `current_attempt_id AS attempt_id` inside the `picked` CTE and returns `p.attempt_id` so the reaper closes the exact expired attempt row (`outcome = 'lease_expired'`) inside the same transaction.

4. **State-machine alignment ahead of Stage 2:**
   - Both retryable `Fail` and expired leases transition `running -> scheduled` with `run_at = now()` (when `attempts < max_attempts`), or `running -> dead` once attempts are exhausted.
   - Routing retries through `scheduled` preserves the canonical `TRANSITIONS` graph in `kiln/queue/state.py` (`running` does not transition directly to `pending`) and prepares directly for Stage 2 jittered backoff and dead-letter handling.

5. **Dispatcher port & optional Redis wake-ups:**
   - `kiln-dispatch` defaults to port `50051` (`KILN_GRPC_PORT=50051`) to avoid colliding with Prometheus on port `9090` in local Docker Compose.
   - Redis pub/sub wake-ups (`kiln:wake:{org_id}:{queue}`) are strictly best-effort latency hints; if Redis is unavailable, `WakeupBus` and `DispatcherServicer.Claim` degrade cleanly to bounded PostgreSQL polling.
