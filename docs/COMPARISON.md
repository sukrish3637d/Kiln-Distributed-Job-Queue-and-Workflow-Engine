# Comparing Kiln with Other Job Queues & Workflow Engines

An engineering comparison between **Kiln** and commonly chosen Python and polyglot systems, highlighting concrete architectural trade-offs rather than marketing claims.

## Architecture & Feature Matrix

| Dimension | Kiln | Celery | Temporal | RQ / Dramatiq / arq | Apache Airflow |
| --- | --- | --- | --- | --- | --- |
| Primary backing store | PostgreSQL 16 (+ optional Redis 7 wake-ups/RL) | Redis / RabbitMQ broker + optional result backend | Cassandra / Postgres / MySQL persistence + Matching/History shards | Redis | PostgreSQL / MySQL metadata DB + external executor |
| Native task & DAG model | First-class jobs **and** conditional JSON-path DAG workflows (`<= 5,000` steps) | Tasks + canvas (`chain`/`chord` stored client/Redis side) | Replayable deterministic workflows + Activities | Flat task queues (`Retry`/`Depends` vary by tool) | Python-defined DAGs (`@dag`, heavy scheduler parsing) |
| Leases & zombie fencing | `30s` leases, `10s` gRPC bidi `Heartbeat`, UUIDv7 `current_attempt_id` fencing | Broker ack/visibility timeout (`acks_late`); no built-in attempt fencing token | Native activity heartbeats, timeouts, event-sourced history fencing | RQ/arq lease timeout; Dramatiq broker ack | Heartbeat & zombie detector per scheduler interval |
| Idempotency & DLQ | Partial unique index `jobs_idem_idx` (`7d` TTL), upsert `dead_letters` + `:retry` / `:discard` | Manual dedupe / external result lookup | Built-in `WorkflowIdReusePolicy` | Manual dedupe in Redis | Manual / logical `execution_date` runs |
| Multi-tenancy & quotas | Shared DB `org_id` + static SQL check, Redis Lua RPS/burst, daily/active quotas, audit log | None built in (separate vhosts/prefixes) | Namespaces (cluster-scoped) | Single-tenant by default | RBAC per Airflow instance, no per-tenant rate/job quotas |
| Python async ergonomics | Native `asyncio` (`asyncpg`, `httpx`, `orjson`, `grpc.aio`, `PYTHONASYNCIODEBUG=1`) | Sync worker pool (`prefork`/`gevent`) primary | Python SDK (`asyncio` + sandboxed deterministic workflow code) | `arq` is `asyncio`; RQ is sync; Dramatiq is threaded | Sync Python tasks on worker containers / Celery / K8s pods |
| Operational footprint | Postgres 16 (+ Redis 7) + `api`, `dispatch`, `scheduler` | Broker + Result Backend + Workers (+ Flower) | Multi-service Temporal server + Elastic/SQL + Workers | Redis + Workers | Webserver + Triggerer + DAG Processor + Scheduler + Workers |
| Latency / throughput fit | Sub-`10 ms` Redis wake-up pickup; PostgreSQL transactional durability (`~3,900` batch enqueue jobs/s single-host) | Very high raw message fan-out via AMQP/Redis (`thousands` msg/s per worker process when non-transactional) | Durable long-running business workflows (days/months) with event replay | Fast lightweight Redis queuing with minimal ceremony | Batch data pipelines at minute/hour granularity |

## When to Choose Kiln

1. **You already run PostgreSQL 16 and want transactional durability without operating Kafka/RabbitMQ/Temporal:** Jobs, workflow DAG state, attempt history, cron schedules, quotas, and audit logs live in PostgreSQL with `FOR UPDATE SKIP LOCKED` and foreign-key integrity.
2. **You need multi-tenant isolation out of the box:** Separate org API keys (Argon2id + SHA-256 cache), RBAC roles (`ADMIN`/`DEVELOPER`/`VIEWER`), `404` cross-tenant hiding, Redis Lua per-org rate limits with graceful local fallback, `usage_daily` accounting, and `audit_logs`.
3. **You execute async Python I/O workloads and multi-step fan-out/conditional workflows:** `kiln_sdk.Worker` integrates natively with `asyncio`, streams heartbeats, supports `Permanent` and `Retry(after=...)`, and honors cooperative `AckCancel`.

## When NOT to Choose Kiln

1. **Long-running deterministic sagas spanning weeks with code-as-history replay:** Use **Temporal**. Kiln models explicit step dependencies (`workflow_steps`) rather than deterministic coroutine event-sourcing replay.
2. **Pure ephemeral fire-and-forget throughput (> 10k single jobs/s) where PostgreSQL WAL fsync is a bottleneck:** Use **Redis Streams / Dramatiq / RabbitMQ / Kafka**. On a single host, Kiln's synchronous `Complete` + shared `(org_id, day)` `usage_daily` transaction capped multi-worker completion at **~17 jobs/s** ([`docs/BENCHMARKS.md`](./BENCHMARKS.md)), while batch enqueue reached **3,911.94 jobs/s**.
3. **Interactive SQL/Spark/dbt data-engineering ecosystems expecting hundreds of pre-built Python operator integrations:** Use **Apache Airflow / Dagster**.
4. **CPU-heavy untrusted code execution requiring OS process isolation by default:** `kiln_sdk.Worker` currently runs async coroutines in-process; CPU-bound work should use user-managed `ProcessPoolExecutor` or isolated worker containers.
