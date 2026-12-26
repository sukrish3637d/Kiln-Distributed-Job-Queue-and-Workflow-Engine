# ADR-006: Advisory-Lock Leader Election for Scheduler Failover

- **Status:** Accepted
- **Date:** 2026-12-26

## Context

Stage 3 adds recurring cron scheduling, async DAG advancement sweeps (`needs_advance = TRUE`), and 7-day idempotency-key expiration alongside lease reaping and due-job promotion. Running multiple `kiln-scheduler` replicas for high availability requires ensuring only one instance drives periodic maintenance sweeps under normal operation while failing over cleanly if the active leader crashes.

## Decisions

1. **PostgreSQL session advisory locks over external consensus systems:**
   - Rather than adding etcd, ZooKeeper, or Raft operational dependencies, `LeaderElector` uses PostgreSQL's built-in session advisory lock: `pg_try_advisory_lock(hashtext('kiln-scheduler'))` (configurable via `KILN_LEADER_LOCK_KEY`).
   - When the active leader exits or hard-crashes (`SIGKILL` / `TerminateProcess`), PostgreSQL automatically releases the session lock as soon as the TCP socket closes or keepalive fails, allowing a standby replica polling every `KILN_LEADER_RETRY_INTERVAL_S` (`2.0s` default) to acquire leadership and resume all loops within seconds.

2. **Dedicated direct connection outside `asyncpg.Pool`:**
   - Session advisory locks are bound to the PostgreSQL backend session. Checking connections out of a shared `asyncpg.Pool` (or running through transaction-mode PgBouncer) would either leak locks across queries or fail to preserve session ownership.
   - `LeaderElector` maintains a single dedicated `asyncpg.connect()` session, polls `SELECT 1` for health, closes the connection immediately when a standby fails to acquire the lock, and requires either a direct PostgreSQL connection or session-mode pooler.

3. **Defense in depth against split-brain overlap:**
   - Correctness never depends solely on advisory-lock exclusivity. Every scheduler sweep (`reap_expired_leases`, `promote_due_jobs`, `lock_due_crons`, `lock_workflows_needing_advance`, `cleanup_expired_idempotency_keys`) still acquires row locks with `FOR UPDATE SKIP LOCKED`, and every cron fire generates a deterministic idempotency key (`cron:{cron_id}:{scheduled_at_utc_iso}`). Even if network delay causes brief overlap between an outgoing leader and an incoming leader, jobs never double-fire and steps never double-advance.
