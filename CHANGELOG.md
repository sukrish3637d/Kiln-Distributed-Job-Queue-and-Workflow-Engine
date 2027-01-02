# Changelog

All notable changes to Kiln are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and Kiln adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [1.0.0] - 2027-01-02

### Added
- **Core Queue & Storage Engine (`Stage 0`, `0001_stage0`):**
  - PostgreSQL 16 raw SQL repository layer across `86` `.sql` files in `kiln/store/sql/` (`77` tenant-scoped, `9` explicitly allowlisted) with `asyncpg` + `orjson` JSONB codecs (`ADR-001`, `ADR-002`).
  - Plain-SQL Alembic migrations (`0001_stage0`..`0005_stage4`) covering `12` tables (`orgs`, `api_keys`, `queues`, `jobs`, `job_attempts`, `workers`, `dead_letters`, `workflows`, `workflow_steps`, `cron_jobs`, `usage_daily`, `audit_logs`).
  - FastAPI REST/JSON control plane (`kiln-api :8000`) with `27` OpenAPI paths (`24` under `/v1`, `3` operational: `/healthz`, `/readyz`, `/metrics`; `35` HTTP operations), RFC 9457 `application/problem+json` error responses, and off-loop `Argon2id` verification (`asyncio.to_thread()`).
- **Distributed Worker Execution (`Stage 1`, `0002_stage1`):**
  - `kiln-dispatch` async gRPC server (`:50051`, `6` RPCs in `proto/kiln/v1/dispatcher.proto`: `Register`, `Claim`, bidirectional streaming `Heartbeat`, `Complete`, `Fail`, `AckCancel`) (`ADR-003`).
  - `30s` leases with `10s` heartbeats, PostgreSQL `now()` authoritative clocks, worker `time.monotonic()` deadlines, UUIDv7 `current_attempt_id` 5-part CAS fencing, and append-only `job_attempts` (`ADR-004`).
  - Best-effort Redis Pub/Sub `WakeupBus` (`kiln:wake:{org_id}:{queue}`) with bounded `1s` polling fallback and `kiln-scheduler` lease reaper and due-job promoter.
  - Standalone `kiln-sdk` (`0.3.0`) packaging with vendored protobuf stubs under `sdk/kiln_sdk/_proto/` (`scripts/sync_sdk_proto.py --check`) verified in isolated wheel imports (`"kiln" not in sys.modules`).
- **Retries, Idempotency, DLQ & CLI (`Stage 2`, `0003_stage2`):**
  - Full-jitter exponential backoff (`base=2.0s`, `cap=600.0s`, exponent cap `60`) with `Permanent` and `Retry(after=...)` SDK exceptions (`math.ceil` rounding to `int32` seconds) (`ADR-005`).
  - Idempotent enqueue (`jobs_idem_idx`, `200 OK` + `Kiln-Idempotent-Replay: true`) and bulk `POST /v1/jobs:batch` (`<= 500` items, single `unnest(...)` insert, quota-boundary replay exemption) + `Client.enqueue_batch()`.
  - Upserted `dead_letters` forensics, `:retry` (`attempts` reset with monotonic `job_attempts.attempt_no`), `:discard`, cooperative `AckCancel`, queue pause/concurrency policies, keyset cursor pagination, and `kilnctl` Typer CLI.
- **Cron Scheduling & Conditional DAG Workflows (`Stage 3`, `0004_stage3`):**
  - DST-safe IANA `ZoneInfo` + `tzdata` crons (`croniter` + `@every <N><s|m|h|d>`) supporting `fire_once`/`skip` (`60s` grace) misfire policies and deterministic idempotency keys.
  - PostgreSQL session advisory-lock leader election (`LeaderElector`) on dedicated direct connections (`ADR-006`), optional `priority_aging_minutes`, and 7-day terminal idempotency cleanup.
  - Kahn topological DAG validator (`<= 5,000` steps, depth `<= 100`), declarative JSON-path condition AST (`eq`, `ne`, `gt`, `gte`, `lt`, `lte`, `in`, `exists`, `not`, `and`, `or`; zero `eval`/`exec`), `continue_on_failure`, inline `< 50` / deferred `>= 50` workflow advancement (`ADR-007`), and `kilnctl wf` / `kilnctl crons`.
- **Multi-Tenancy, Quotas & Observability (`Stage 4`, `0005_stage4`):**
  - RBAC truth table (`docs/RBAC.md`), `404` cross-tenant hiding rule, CI static SQL `org_id` guard (`scripts/check_org_id_scoping.py`), SHA-256 `VerifiedKeyCache` (`30s` TTL, immediate revocation eviction), throttled `last_used_at` writes, Redis Lua token-bucket rate limiter with per-process fallback, per-org resource quotas (`usage_daily`), and metadata-safe `audit_logs` (`ADR-008`).
  - Secret-redacting `structlog` JSON logging, low-cardinality Prometheus metrics (`/metrics`, dispatch `:9101`, scheduler `:9102`) with `kiln_event_loop_lag_seconds`, W3C `traceparent` propagation via `jobs.payload_meta`, `4` provisioned Grafana dashboards, `10` Prometheus alert rules, and digest-pinned Docker Compose stack.
- **Performance, Packaging & Documentation (`Stage 5`):**
  - PostgreSQL 16 `EXPLAIN (ANALYZE, BUFFERS)` verification across 11 hot-path queries ([`docs/EXPLAIN_PLANS.md`](docs/EXPLAIN_PLANS.md)).
  - Reproducible benchmark harness ([`benchmarks/bench_kiln.py`](benchmarks/bench_kiln.py), [`benchmarks/api_enqueue_k6.js`](benchmarks/api_enqueue_k6.js)) with single-host caveats and raw metrics ([`docs/BENCHMARKS.md`](docs/BENCHMARKS.md)).
  - Multi-stage non-root [Dockerfile](Dockerfile) (`UID 10001`), Helm 3 chart (`deploy/helm/kiln/`, `helm lint --strict`), [`deploy/k8s/README.md`](deploy/k8s/README.md), [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md), [`docs/SEMANTICS.md`](docs/SEMANTICS.md), [`docs/COMPARISON.md`](docs/COMPARISON.md), [`docs/PORTFOLIO_PACK.md`](docs/PORTFOLIO_PACK.md), and [`docs/RELEASE_CHECKLIST.md`](docs/RELEASE_CHECKLIST.md).

### Fixed
- Avoided cleared `jobs.current_attempt_id = NULL` race in `reap_expired_leases.sql` by capturing `p.attempt_id` inside the `picked` CTE (`ADR-004`).
- Fixed duplicate `HeartbeatResponse(cancel_requested=True)` handling vs. dedicated `AckCancel` cancellation in `sdk/kiln_sdk/worker.py` (`ADR-005`).
- Resolved standalone `kiln-sdk` wheel `ModuleNotFoundError: No module named 'kiln'` by vendoring generated stubs into `sdk/kiln_sdk/_proto/` with CI drift check (`scripts/sync_sdk_proto.py --check`).
- Fixed PEP 639 metadata conflict in `sdk/pyproject.toml` by removing deprecated `License ::` Trove classifier alongside `license = "Apache-2.0"`.
- Eliminated `75` pytest deprecation warnings (`OrjsonResponse` replacing FastAPI `ORJSONResponse` and modern `PostgresContainer` constructor usage -> `160 passed, 0 warnings`).
- Reduced 1,000-step incremental workflow SQL read latency from `2.059 ms` (`shared hit=293`) to `0.556 ms` combined (`steps_deps_gin_idx` GIN + keyed fetch + rollup aggregate), lowering the 1,000-step DAG benchmark runtime from `115.188s` to `100.594s`.
