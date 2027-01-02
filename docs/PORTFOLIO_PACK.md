# Kiln Portfolio Pack

Concrete demo script, technical blog outline grounded in real implementation issues solved while building Kiln, and an actionable upstream open-source PR candidate checklist.

---

## 1. 3-Minute Live Demo Script

### `0:00–0:30` — Architecture & Stack Bring-Up
- **Narrative:** Introduce Kiln as a multi-tenant Python 3.12 job queue & DAG engine backed by PostgreSQL 16 (`86` raw SQL files, zero ORM) + best-effort Redis 7 wake-ups + FastAPI control plane (`:8000`) + `grpc.aio` worker dispatcher (`:50051`) + advisory-lock HA scheduler.
- **Commands:**
  ```bash
  make up && make migrate
  # Start API, gRPC dispatcher, scheduler, and check Grafana :3000 (4 dashboards)
  curl -s http://localhost:8000/readyz
  ```

### `0:30–1:15` — Org Provisioning, Batch Enqueue (`POST /v1/jobs:batch`) & Redis Wake-Up
- **Narrative:** Show bootstrap org creation returning one-time Bearer key (`Argon2id` offloaded via `asyncio.to_thread()`), idempotent batch ingestion (`3,911.94 jobs/s` single-host measured), and instant Redis wake-up pickup (`9.91 ms` p50 vs `1,503.28 ms` polling fallback).
- **Commands:**
  ```bash
  export KILN_API_KEY=$(curl -s -X POST http://localhost:8000/v1/orgs \
    -H "X-Bootstrap-Token: kiln-dev-bootstrap-token" \
    -H "Content-Type: application/json" \
    -d '{"name":"demo-org","plan":"pro"}' | python -c "import sys,json; print(json.load(sys.stdin)['api_key'])")
  uv run kilnctl jobs enqueue emails '{"to":"ada@example.com"}' --idempotency-key demo-1
  ```

### `1:15–2:00` — Poison Job DLQ Retry & Conditional DAG Workflow
- **Narrative:** Show `Permanent`/`Retry` failure handling into `dead_letters`, inspecting/retrying via `kilnctl dlq`, and submitting a conditional workflow where falsy branches mark `workflow_steps.status = 'skipped'` without `eval()`.
- **Commands:**
  ```bash
  uv run kilnctl dlq list --queue emails
  uv run kilnctl wf submit workflow.json
  uv run kilnctl wf get <workflow_id> --watch
  ```

### `2:00–2:35` — Hard-Kill Recovery / Redis-Outage Resilience
- **Narrative:** Explain fencing tokens (`current_attempt_id`) preventing zombie completions after a `SIGKILL` lease expiration (`reap_expired_leases.sql`), or demonstrate pausing/stopping Redis (`docker compose stop redis`) while `kiln-api` rate limits and `kiln-dispatch` polling continue serving traffic cleanly (`kiln_ratelimit_degraded_total`, `kiln_wakeup_degraded_total`).

### `2:35–3:00` — Evidence Recap (`EXPLAIN`, Benchmarks, Helm)
- Highlight [`docs/EXPLAIN_PLANS.md`](./EXPLAIN_PLANS.md) (`2.059 -> 0.556 ms` incremental DAG reads), [`docs/BENCHMARKS.md`](./BENCHMARKS.md) (including the candid single-host `~17 jobs/s` completion bottleneck), and production Helm lint/non-root Docker build (`deploy/k8s/README.md`).

---

## 2. Technical Blog Post Outline

**Title Candidates:**
- *What Actually Happened When We Built a Multi-Tenant Job Queue on PostgreSQL 16 (Without an ORM)*
- *SKIP LOCKED, Fencing Tokens, and Finding Our Own Bottleneck: Engineering Notes from Kiln*

**Outline:**
1. **Why PostgreSQL + Raw SQL (`kiln/store/sql/`) Instead of an ORM:** Partial indexes (`jobs_claim_idx`), `unnest(...) WITH ORDINALITY`, static `org_id` SQL auditing across `86` files (`scripts/check_org_id_scoping.py`), and `KILN_DB_STATEMENT_CACHE_SIZE=0` for PgBouncer.
2. **Real Bug #1 — The Cleared Column in `reap_expired_leases.sql`:** Updating `current_attempt_id = NULL` on expired jobs erased the attempt UUID before closing `job_attempts`; solved by capturing `current_attempt_id AS attempt_id` in the `picked` CTE (`p.attempt_id`).
3. **Real Bug #2 — `Retry(after=0.5)` and `AckCancel` Semantics:** Rounding `optional int32 retry_after_s` with `math.ceil()` so sub-second delays do not truncate to zero, and separating cooperative cancellation (`AckCancel`) from retryable/dead `Fail` RPCs (`ADR-005`).
4. **Real Bug #3 — Packaging `kiln-sdk` Standalone:** Catching `ModuleNotFoundError: No module named 'kiln'` in an isolated wheel import check (`ADR-008`), fixed by vendoring `_proto` stubs in `sdk/kiln_sdk/_proto/` with a CI drift guard (`scripts/sync_sdk_proto.py --check`).
5. **Optimizing the 1,000-Step DAG With `EXPLAIN (ANALYZE, BUFFERS)`:** Dropping incremental completion SQL read time from `2.059 ms` (`shared hit=293`) to `0.556 ms` (`steps_deps_gin_idx` GIN + keyed fetch + rollup aggregate), moving the 1,000-step test from `115.188s` to `100.594s`.
6. **Honest Benchmark Lesson — Why Workers Plateaued at `~17 jobs/s`:** Reporting [`docs/BENCHMARKS.md`](./BENCHMARKS.md) candidly — batch ingestion hit `3,911.94 jobs/s`, while co-located 1/2/4 workers hit a flat wall on synchronous `Complete` commits contending on `usage_daily (org_id, day)` row locks, and how buffered metrics flushes (`COPY` / periodic counters) would unlock horizontal worker scaling.

---

## 3. Open-Source PR Candidate Checklist *(Actionable Candidates — Not Yet Submitted)*

- [ ] **`testcontainers-python` — Windows Named-Pipe & `PostgresContainer` Import Docs:** Document `DOCKER_HOST=npipe:////./pipe/dockerDesktopLinuxEngine` and current non-deprecated `PostgresContainer` import usage for Python 3.12 + Windows Docker Desktop (`tests/conftest.py` cleanup removed 75 deprecation warnings).
  - *Minimal repro step:* Compare old `testcontainers.postgres` / legacy driver docs vs current `PostgresContainer("postgres:16-alpine")` + Windows pipe behavior in a 10-line pytest fixture.
- [ ] **`FastAPI` — `ORJSONResponse` Deprecation Migration Doc / Custom Response Recipe:** Contribute a clean migration snippet showing `fastapi.responses.Response` subclass using `orjson.dumps(..., option=orjson.OPT_NON_STR_KEYS)` matching `kiln/api/responses.py` with RFC 9457 `ProblemDetailError` handling.
  - *Minimal repro step:* Run FastAPI >= 0.135 with `PYTHONWARNINGS=error::DeprecationWarning` using `ORJSONResponse` vs `OrjsonResponse`.
- [ ] **`asyncpg` — Transaction-Mode PgBouncer `statement_cache_size=0` Docs Clarity:** Add a concise cross-reference in pool configuration examples illustrating both `statement_cache_size=0` and custom `set_type_codec("jsonb", ...)` registration when behind PgBouncer.
