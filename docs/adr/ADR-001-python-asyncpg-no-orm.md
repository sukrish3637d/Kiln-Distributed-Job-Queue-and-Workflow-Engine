# ADR-001: Python 3.12 + Raw `asyncpg` SQL Without an ORM

- **Status:** Accepted
- **Date:** 2026-12-15

## Context

Kiln is a multi-tenant distributed job queue and DAG workflow engine backed by PostgreSQL 16. Its hot path relies on concurrency-sensitive SQL primitives (`FOR UPDATE SKIP LOCKED`, partial covering indexes, `unnest(...) WITH ORDINALITY`, `make_interval`, CTE updates, and strict `org_id` tenant scoping) where query plans, round-trip counts, and transaction boundaries directly govern correctness and tail latency.

We evaluated two primary axes:
1. **Runtime:** Python 3.12 (`asyncio` + `uvicorn` + `asyncpg` + `orjson`) vs. Go.
2. **Data access:** Raw parameterized SQL via `asyncpg` vs. SQLAlchemy ORM.

## Decision

Kiln uses **Python 3.12** with **raw parameterized SQL executed directly via `asyncpg`**, without SQLAlchemy ORM models anywhere in `kiln/`.

### Trade-offs

- **Vs. Go:** Single-process Python has roughly **2–4x lower raw single-process throughput** than Go for CPU-bound serialization and HTTP framing. We accept this trade-off for faster iteration across DAG orchestration, rich Pydantic v2 schema validation, and Python ecosystem ergonomics, and mitigate the throughput gap through:
  - **Process-per-core scaling** (`uvicorn` workers across CPU cores, with `uvloop` + `httptools` on Linux).
  - **`orjson`** for FastAPI response serialization and `asyncpg` custom `json`/`jsonb` codecs.
  - **`FOR UPDATE SKIP LOCKED`** batch claiming in a single round trip (`kiln/store/sql/claim_jobs.sql`).
  - **Explicit `EXPLAIN (ANALYZE, BUFFERS)` query plans** against partial indexes (`jobs_claim_idx`, `jobs_lease_idx`, `jobs_scheduled_idx`, `jobs_idem_idx`) rather than ORM-generated SQL.
- **Vs. SQLAlchemy ORM:** ORMs obscure exact SQL text, encourage N+1 / implicit lazy-loading queries, and add session-state overhead on hot claim/lease loops. Keeping SQL explicit guarantees predictable plans and makes tenant isolation (`WHERE org_id = $1`) directly auditable in code review. (Alembic still uses `sqlalchemy` solely inside `migrations/alembic/env.py` with plain SQL `op.execute()` migrations.)

## Guardrails & Operational Rules

1. **Raw SQL organization:** Multi-statement or hot-path queries live in `kiln/store/sql/*.sql` and are executed via `asyncpg` with explicit positional parameters (`$1`, `$2`, ...). Every tenant-scoped query must filter by `org_id`.
2. **Typed boundaries:** External request/response payloads and repository records are validated at system boundaries using **Pydantic v2** (`BaseModel`) with `mypy --strict` across `kiln/`.
3. **Static enforcement via Ruff (`TID251`):** `pyproject.toml` bans `time.sleep`, `requests`, `psycopg`, `psycopg2`, and `sqlalchemy` across `kiln/` to prevent accidental blocking I/O or ORM usage (`migrations/**` and `tests/**` are exempted).
4. **Non-blocking event loop:** CPU-intensive Argon2id hashing and verification (`kiln/auth/hashing.py`) are offloaded via `asyncio.to_thread()`. CI runs with `PYTHONASYNCIODEBUG=1`, and integration tests attach a debug listener that fails any test if an event-loop callback exceeds 100 ms.
5. **PgBouncer transaction-pooling caveat:** `asyncpg` enables a per-connection prepared statement cache by default (`KILN_DB_STATEMENT_CACHE_SIZE=1024`). When deploying behind PgBouncer in **transaction** or **statement** pooling mode, set `KILN_DB_STATEMENT_CACHE_SIZE=0` so prepared statements do not fail across pooled backend connections.
