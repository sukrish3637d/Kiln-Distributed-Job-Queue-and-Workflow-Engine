# ADR-002: Raw SQL Files in `kiln/store/sql/` and Plain-SQL Alembic Migrations

- **Status:** Accepted
- **Date:** 2027-01-02

## Context

Building directly on [ADR-001](./ADR-001-python-asyncpg-no-orm.md), Kiln needed a durable repository layout and migration workflow for 12 PostgreSQL 16 tables across 5 Alembic revisions (`0001_stage0` through `0005_stage4`) without drifting back into ORM models, implicit session state, or Alembic schema autogeneration.

Hot-path queue operations rely on PostgreSQL-specific SQL constructs that ORMs either wrap awkwardly or obscure completely:
- `FOR UPDATE SKIP LOCKED` combined with deterministic sorted queue locking and conditional `count_running_in_queue.sql` caps.
- CTE-based state updates that capture pre-mutation values before clearing columns (for example, `picked` CTE capturing `current_attempt_id AS attempt_id` in `reap_expired_leases.sql`).
- Bulk `INSERT ... SELECT ... FROM unnest(...) ON CONFLICT (org_id, idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING RETURNING ...` (`enqueue_jobs_batch.sql`).
- Specialized partial covering indexes (`jobs_claim_idx`, `jobs_lease_idx`, `jobs_scheduled_idx`, `jobs_idem_idx`, `dead_letters_active_idx`, `workflows_advance_idx`) and GIN array indexing (`steps_deps_gin_idx` on `workflow_steps.depends_on`).

## Decision

Kiln keeps **all 86 SQL queries as standalone `.sql` files under `kiln/store/sql/`** executed via `asyncpg` with positional parameters (`$1`, `$2`, ...), paired with **plain-SQL Alembic migrations (`op.execute()`)** under `migrations/alembic/versions/` (`downgrade()` required for every revision, tested in `make migrate-check`).

Key operational rules tied to this layout:
1. **Static multi-tenant verification:** `scripts/check_org_id_scoping.py` runs in CI across all `.sql` files under `kiln/store/sql/` (`77` tenant-scoped queries verified against `org_id`; `9` explicitly allowlisted with justification).
2. **Real plan verification:** `scripts/explain_hot_paths.py` executes `kiln/store/sql/*.sql` directly against PostgreSQL 16 to generate [`docs/EXPLAIN_PLANS.md`](../EXPLAIN_PLANS.md) (`EXPLAIN (ANALYZE, BUFFERS)`), guaranteeing zero drift between documented plans and production SQL.
3. **Custom `orjson` codecs:** `kiln/store/pool.py` configures `orjson` JSON/JSONB codecs on every connection and respects `KILN_DB_STATEMENT_CACHE_SIZE` (`0` for PgBouncer transaction-mode deployments).

## Consequences & Trade-offs

- **Pro — Zero ORM translation ambiguity:** Exact lock ordering, `WHERE org_id = $1` scoping, `make_interval`, partial-index predicates, and `EXPLAIN` plans match what developers inspect line for line in `kiln/store/sql/`.
- **Pro — Clean Alembic migrations without runtime ORM baggage:** Alembic uses SQLAlchemy only inside `migrations/alembic/env.py` (`NullPool` + `postgresql+asyncpg://`) while `kiln/` enforces Ruff `TID251` banning `sqlalchemy`, `psycopg`, and `psycopg2`.
- **Con — Manual column-list and schema synchronization:** Adding a column to `jobs` (such as `retry_base_s` and `retry_cap_s` in Stage 2) requires updating every `SELECT`/`RETURNING` projection across matching `.sql` files (for example, `enqueue_job.sql`, `enqueue_jobs_batch.sql`, `claim_jobs.sql`, `claim_jobs_aged.sql`, `get_job.sql`).
- **Con — Explicit `ALLOWLIST` discipline:** System-wide scheduler sweeps (`-- system-wide scheduler sweep (multi-org)`), global advisory locks, and `orgs` PK lookups require explicit allowlist review in `scripts/check_org_id_scoping.py` whenever new non-tenant SQL files are added.
- **Con — No cross-database portability:** Relying on `SKIP LOCKED`, `unnest(...) WITH ORDINALITY`, `pg_try_advisory_lock`, `GIN`, and partial unique indexes ties Kiln intentionally to PostgreSQL 16+.
