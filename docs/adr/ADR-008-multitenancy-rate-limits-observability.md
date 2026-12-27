# ADR-008: Multi-Tenancy Isolation, Rate Limits, and Observability

- **Status:** Accepted
- **Date:** 2026-12-27

## Context

Serving multiple organizations on a single Kiln cluster requires strict tenant isolation at the database and API layers, protection against noisy neighbors via atomic distributed rate limiting and resource quotas, fast API-key verification without blocking the asyncio event loop, immutable auditing, and low-cardinality operational observability.

## Decisions

1. **Shared-Table `org_id` Multi-Tenancy + CI Static SQL Guard + `404` Non-Existence Rule:**
   - Every tenant-owned table (`api_keys`, `queues`, `jobs`, `job_attempts`, `workers`, `dead_letters`, `workflows`, `workflow_steps`, `cron_jobs`, `usage_daily`, `audit_logs`) carries `org_id REFERENCES orgs(id) ON DELETE CASCADE`.
   - Every query, update, cancel, retry, discard, and delete derives `auth.org_id` solely from the verified PostgreSQL `api_keys` row and filters by `org_id`.
   - `scripts/check_org_id_scoping.py` statically checks all 81 SQL files under `kiln/store/sql/` in CI (72 tenant-scoped queries verified in `WHERE` clauses or `INSERT` statements; 9 explicitly allowlisted for multi-org scheduler sweeps, global advisory locks, or `orgs` primary-key lookups).
   - Cross-tenant resource lookups/mutations return **`404 Not Found`** (never `403`) to prevent cross-tenant UUID and name enumeration, while same-tenant insufficient-role requests return `403 Forbidden`.

2. **`VerifiedKeyCache` (SHA-256 Digest Keys, 30s TTL, LRU, Throttled `last_used_at`):**
   - `kiln/auth/cache.py` hashes raw Bearer tokens with SHA-256 before lookup (`_entries` never holds plaintext keys) with default `ttl_s = 30.0`, `max_size = 4096` LRU eviction, and `api_key_touch_interval_s = 60.0` throttling on `api_keys.last_used_at` writes.
   - `DELETE /v1/api-keys/{key_id}` evicts the local process cache immediately.
   - **Trade-off:** On multi-replica deployments without distributed key-revocation pub/sub, peer replicas may observe up to `<= 30s` (`auth_cache_ttl_s`) staleness on a newly revoked key before TTL expiry; this is an explicit operational bound documented for operators.

3. **Atomic Redis Lua Token Bucket with Per-Process Fallback:**
   - `kiln/queue/ratelimit.py` implements per-org sustained RPS + burst enforcement using a single Redis Lua script reading `redis.call('TIME')` (immune to API/worker clock skew), `EVALSHA` with automatic `NoScriptError` reload, and bounded `PEXPIRE` TTL cleanup.
   - On Redis outage or timeout (`rate_limit_local_fallback = True`), requests fall back to an in-process monotonic token bucket and increment `kiln_ratelimit_degraded_total` without failing API traffic with `500`s.

4. **Resource Quotas, Daily Usage Rollups, and Metadata-Safe Audit Logs:**
   - Per-org policies in `orgs` enforce daily jobs, active jobs, max queues, and max crons, returning **`429 Too Many Requests`** (`https://kiln.dev/problems/quota-exceeded`, distinct from `403` RBAC).
   - Idempotent `POST /v1/jobs` replays check `idempotency_key` before enforcing quotas so duplicate client retries succeed cleanly at the quota boundary without inflating `usage_daily.jobs_enqueued`.
   - `usage_daily` aggregates daily outcomes inside job/workflow/reaper DB transactions (`jobs -> workflows -> usage_daily -> audit_logs` lock order).
   - `audit_logs` records security and lifecycle mutations while excluding plaintext API keys, `key_hash`, Bearer headers, and full job payloads.

5. **Observability Discipline & Packaging:**
   - Prometheus collectors in `kiln/observability/metrics.py` restrict labels to low-cardinality dimensions (route templates like `/v1/jobs/{job_id}`, queue, outcome, loop), never `org_id` or `job_id`, alongside an asyncio `kiln_event_loop_lag_seconds` background monitor.
   - OpenTelemetry defaults to `otel_enabled = False`, propagates W3C `traceparent`/`tracestate` through `jobs.payload_meta`, and `structlog` JSON logs automatically inject `trace_id`/`span_id` and redact secret keys/tokens.
   - Four provisioned Grafana dashboards (`deploy/compose/grafana/provisioning/dashboards/json/`) and 10 `promtool`-verified Prometheus alert rules (`deploy/compose/prometheus/alerts.yml`) ship alongside Compose services pinned to verified local `@sha256:` image digests.
   - **Standalone `kiln-sdk` wheel finding:** `make build-sdk` (`uv build --no-sources --clear sdk`) emits a clean `kiln_sdk-0.3.0` wheel containing only `kiln_sdk/*` and minimal runtime dependencies, but importing `Worker` standalone without the repo root currently raises `ModuleNotFoundError: No module named 'kiln'` due to `from kiln.v1 import dispatcher_pb2, dispatcher_pb2_grpc`. Generated protobuf stubs should be vendored under `sdk/kiln_sdk/_proto/` before publishing `kiln-sdk` to TestPyPI/PyPI.
