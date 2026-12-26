# ADR-007: Inline vs. Scheduler DAG Workflow Advancement

- **Status:** Accepted
- **Date:** 2026-12-26

## Context

When a workflow step job reaches a terminal state (`succeeded`, `dead` after exhausting retries, or `cancelled`), Kiln must evaluate downstream step readiness, conditional branching (`$.step.result...`), failure propagation (`continue_on_failure`), and overall workflow completion (`succeeded` or `failed`). Advancing a small chain asynchronously adds unnecessary polling latency between steps, whereas advancing a massive fan-out (hundreds or thousands of children) inline inside a worker's `Complete`/`Fail`/`AckCancel` RPC would spike gRPC tail latency and lock durations.

## Decisions

1. **Dual-path advancement (`SYNC_DAG_ADVANCE_CHILD_LIMIT = 50`):**
   - Inside the terminal job's DB transaction (`complete()`, terminal `fail()`, `ack_cancel()`, and `reap_expired_leases()`), `on_workflow_job_terminal()` updates the step row and counts direct dependent children using `steps_deps_gin_idx` (`depends_on @> ARRAY[step_key]`).
   - If `child_count < 50`, `advance_workflow()` runs **inline in the same transaction**, immediately promoting eligible downstream jobs (`blocked -> pending`), skipping falsy conditional branches (`skipped`), cascading cancellations across `skipped` edges, and publishing post-commit Redis wake-ups.
   - If `child_count >= 50`, the job transaction sets `workflows.needs_advance = TRUE` (`workflows_advance_idx`) and returns immediately, deferring evaluation to `kiln-scheduler`'s periodic `dag_advance_interval_s` (`0.5s`) sweep.

2. **Parent-row serialization and deadlock retry on cancellation:**
   - `advance_workflow()` locks the parent `workflows` row `FOR UPDATE` (`lock_workflow.sql`) and loads all step states in one query (`get_workflow_step_states.sql`). This serializes concurrent fan-in completions cleanly without N+1 queries during multi-hop cascading skips.
   - Because job completion acquires `jobs -> workflows` while `cancel_workflow()` locks `workflows -> jobs`, `WorkflowRepository.cancel_workflow()` retries once automatically on `asyncpg.DeadlockDetectedError`.

3. **Unchanged `JobStatus` state machine with separate `workflow_steps.status`:**
   - `workflow_steps.status` introduces `'skipped'` and `'failed'` directly on step rows, while skipped blocked jobs transition through existing `blocked -> cancelled` in `jobs` with `cancel_requested = FALSE`. This keeps `kiln/queue/state.py` (`JobStatus` and `TRANSITIONS`) unchanged.
