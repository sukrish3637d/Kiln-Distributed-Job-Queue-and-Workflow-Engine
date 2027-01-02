# ADR-003: Dual Control/Data Plane (FastAPI REST + `grpc.aio`) and Best-Effort Redis Wake-Up Bus

- **Status:** Accepted
- **Date:** 2027-01-02

## Context

Kiln serves two fundamentally different traffic profiles:
1. **External producers, operators, and web/CLI clients:** Require standard HTTP/JSON ergonomics, OpenAPI introspection, RFC 9457 Problem Details (`application/problem+json`), cursor pagination, `Kiln-Idempotent-Replay` headers, RBAC (`ADMIN`/`DEVELOPER`/`VIEWER`), and batch ingestion (`POST /v1/jobs:batch`).
2. **Worker fleets executing leased jobs:** Maintain long-lived multiplexed streams for heartbeats, claim long-polling (`wait_ms` up to `30,000 ms`), low-overhead completion/failure calls, and explicit cooperative cancellation (`AckCancel`).

Using pure HTTP polling for workers wastes DB connections and inflates pickup latency, while exposing gRPC-only APIs to every caller complicates curl debugging, CLI tooling, Ingress routing, and REST client integration.

## Decision

Kiln splits communication across two protocols backed by shared PostgreSQL repositories and a best-effort Redis wake-up bus:

1. **Control & ingestion plane (`kiln-api`, FastAPI + `uvicorn` on `:8000`):** Exposes `27` OpenAPI paths (`24` under `/v1`, `3` operational routes `/healthz`, `/readyz`, `/metrics`; `35` total HTTP operations) using `OrjsonResponse` (`kiln/api/responses.py`).
2. **Worker execution plane (`kiln-dispatch`, `grpc.aio` + Protobuf on `:50051`):** Exposes `6` RPCs in [`proto/kiln/v1/dispatcher.proto`](../../proto/kiln/v1/dispatcher.proto) (`Register`, `Claim`, bidirectional streaming `Heartbeat`, `Complete`, `Fail`, `AckCancel`), carrying raw JSON `bytes` for job `payload_json`, `payload_meta_json`, and `result_json` to avoid recursive Protobuf `Struct` conversion overhead.
3. **Fire-and-forget Redis Pub/Sub `WakeupBus` (`kiln:wake:{org_id}:{queue}`):** After database transactions commit new runnable work (HTTP enqueue, batch enqueue, retryable `Fail`, reaper/promoter/cron/DAG sweeps), Kiln publishes `"1"` to Redis best-effort. Dispatcher `Claim` long-polls subscribe to queue channels and fall back cleanly to `KILN_CLAIM_POLL_INTERVAL_S` (`1.0s`) on Redis errors or timeouts.

## Consequences & Trade-offs

- **Pro — Measured pickup latency improvement:** In [`docs/BENCHMARKS.md`](../BENCHMARKS.md) Workload C, Redis wake-ups achieved **9.91 ms** p50 enqueue-to-claim latency compared to **1,503.28 ms** under polling fallback with unreachable Redis.
- **Pro — Zero correctness coupling to Redis:** Redis loss never causes job loss, duplicate execution, or `500` responses; `WakeupBus` degrades to bounded DB polling and increments `kiln_wakeup_degraded_total` (`docs/BENCHMARKS.md`, `tests/chaos/test_stage4_redis_outage.py`).
- **Con — HTTP/2 L4 load-balancer pinning on Kubernetes:** Long-lived gRPC connections pin to one `kiln-dispatch` pod behind standard ClusterIP L4 services. The Helm chart mitigates this via headless DNS round-robin (`dispatch.service.headless: true` default) or an L7 gRPC proxy/mesh (`deploy/k8s/README.md`).
- **Con — Stream-open auth vs. mid-stream key revocation:** Bidirectional `Heartbeat` authenticates when opening the gRPC call; revoking a key updates PostgreSQL immediately and evicts local `VerifiedKeyCache`, while already-open heartbeat streams continue until stream reconnect or `VerifiedKeyCache` TTL (`<= 30s`) across peer replicas.
- **Con — Non-durable Pub/Sub miss window & wake-up thundering herd:** Because Redis Pub/Sub does not buffer messages published in the sub-millisecond window after `claim_jobs()` returns empty and before `SUBSCRIBE` completes, occasional sequential jobs fall back to the `1s` poll tick (reflected in Workload C's `9.91 ms` p50 vs. `1,012.40 ms` p95). Conversely, when multiple idle workers wake simultaneously on one signal, `FOR UPDATE SKIP LOCKED` prevents double-claiming while causing benign empty second polls.
