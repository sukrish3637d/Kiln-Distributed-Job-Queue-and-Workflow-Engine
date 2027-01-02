# Kiln RBAC & Multi-Tenant Authorization Truth Table

Every tenant-owned API request and gRPC RPC authenticates an API key (`Authorization: Bearer kiln_<prefix>_<secret>`), derives `auth.org_id` exclusively from PostgreSQL `api_keys`, and scopes all reads, writes, cancels, and deletes by `org_id`.

## Cross-Tenant Isolation Rule

- A valid Bearer API key belonging to **Org B** querying, mutating, cancelling, retrying, discarding, or deleting any resource ID/name owned by **Org A** MUST receive **`404 Not Found`** (never `403 Forbidden`), preventing cross-tenant UUID and name enumeration.
- Missing, malformed, or revoked Bearer tokens receive **`401 Unauthorized`** (HTTP) or **`UNAUTHENTICATED`** (gRPC).
- Valid credentials whose role lacks permission for the requested operation receive **`403 Forbidden`** (HTTP) or **`PERMISSION_DENIED`** (gRPC).
- Bootstrap routes require `X-Bootstrap-Token` (constant-time comparison against `KILN_BOOTSTRAP_TOKEN`) and reject Bearer API keys without the bootstrap token (`401`).

## Implemented HTTP Endpoints (Stage 0–3)

| Method & Path | Public / Unauth | `BOOTSTRAP` (`X-Bootstrap-Token`) | `VIEWER` | `DEVELOPER` | `ADMIN` |
| --- | --- | --- | --- | --- | --- |
| `GET /healthz` | `200` | `200` | `200` | `200` | `200` |
| `GET /readyz` | `200` / `503` | `200` / `503` | `200` / `503` | `200` / `503` | `200` / `503` |
| `POST /v1/orgs` | `401` | `201` / `409` | `401` | `401` | `401` |
| `POST /v1/jobs` | `401` | `401` | `403` | `201` / `200` / `413` | `201` / `200` / `413` |
| `POST /v1/jobs:batch` | `401` | `401` | `403` | `201` / `200` / `413` / `429` | `201` / `200` / `413` / `429` |
| `GET /v1/jobs` | `401` | `401` | `200` | `200` | `200` |
| `POST /v1/jobs:claim` | `401` | `401` | `403` | `200` | `200` |
| `GET /v1/jobs/{job_id}` | `401` | `401` | `200` / `404` | `200` / `404` | `200` / `404` |
| `POST /v1/jobs/{job_id}:cancel` | `401` | `401` | `403` | `200` / `404` / `409` | `200` / `404` / `409` |
| `POST /v1/jobs/{job_id}:retry` | `401` | `401` | `403` | `200` / `404` / `409` | `200` / `404` / `409` |
| `GET /v1/queues` | `401` | `401` | `403` | `403` | `200` |
| `POST /v1/queues` | `401` | `401` | `403` | `403` | `201` / `409` |
| `PATCH /v1/queues/{name}` | `401` | `401` | `403` | `403` | `200` / `400` / `404` |
| `GET /v1/queues/{name}/stats` | `401` | `401` | `200` | `200` | `200` |
| `GET /v1/dlq` | `401` | `401` | `200` | `200` | `200` |
| `GET /v1/dlq/{job_id}` | `401` | `401` | `200` / `404` | `200` / `404` | `200` / `404` |
| `POST /v1/dlq/{job_id}:discard` | `401` | `401` | `403` | `200` / `404` / `409` | `200` / `404` / `409` |
| `GET /v1/workers` | `401` | `401` | `200` | `200` | `200` |
| `POST /v1/workflows` | `401` | `401` | `403` | `201` / `400` / `413` | `201` / `400` / `413` |
| `GET /v1/workflows` | `401` | `401` | `200` | `200` | `200` |
| `GET /v1/workflows/{workflow_id}` | `401` | `401` | `200` / `404` | `200` / `404` | `200` / `404` |
| `POST /v1/workflows/{workflow_id}:cancel` | `401` | `401` | `403` | `200` / `404` / `409` | `200` / `404` / `409` |
| `GET /v1/crons` | `401` | `401` | `403` | `403` | `200` |
| `POST /v1/crons` | `401` | `401` | `403` | `403` | `201` / `400` / `409` / `413` |
| `GET /v1/crons/{cron_id}` | `401` | `401` | `403` | `403` | `200` / `404` |
| `PATCH /v1/crons/{cron_id}` | `401` | `401` | `403` | `403` | `200` / `400` / `404` / `409` / `413` |
| `DELETE /v1/crons/{cron_id}` | `401` | `401` | `403` | `403` | `204` / `404` |

## Implemented gRPC Dispatcher RPCs (`kiln.v1.Dispatcher`)

| RPC Method | Public / Unauth | `BOOTSTRAP` | `VIEWER` | `DEVELOPER` | `ADMIN` |
| --- | --- | --- | --- | --- | --- |
| `Register` | `UNAUTHENTICATED` | `UNAUTHENTICATED` | `PERMISSION_DENIED` | `OK` / `INVALID_ARGUMENT` | `OK` / `INVALID_ARGUMENT` |
| `Claim` | `UNAUTHENTICATED` | `UNAUTHENTICATED` | `PERMISSION_DENIED` | `OK` / `INVALID_ARGUMENT` | `OK` / `INVALID_ARGUMENT` |
| `Heartbeat` | `UNAUTHENTICATED` | `UNAUTHENTICATED` | `PERMISSION_DENIED` | `OK` | `OK` |
| `Complete` | `UNAUTHENTICATED` | `UNAUTHENTICATED` | `PERMISSION_DENIED` | `OK` | `OK` |
| `Fail` | `UNAUTHENTICATED` | `UNAUTHENTICATED` | `PERMISSION_DENIED` | `OK` | `OK` |
| `AckCancel` | `UNAUTHENTICATED` | `UNAUTHENTICATED` | `PERMISSION_DENIED` | `OK` | `OK` |

## Planned Stage 4 Endpoints (Target Matrix)

| Method & Path | Public / Unauth | `BOOTSTRAP` | `VIEWER` | `DEVELOPER` | `ADMIN` | Notes |
| --- | --- | --- | --- | --- | --- | --- |
| `GET /v1/api-keys` | `401` | `401` | `403` | `403` | `200` | Never returns `key_hash` or raw secrets |
| `POST /v1/api-keys` | `401` | `401` | `403` | `403` | `201` | Returns raw API key once on creation |
| `DELETE /v1/api-keys/{key_id}` | `401` | `401` | `403` | `403` | `204` / `404` | Revokes key (`revoked_at = now()`) |
| `GET /v1/org/usage` | `401` | `401` | `200` | `200` | `200` | Read-only daily usage counters & quota summary |
| `GET /v1/org/quotas` | `401` | `401` | `200` | `200` | `200` | Inspect current org quota & rate-limit settings |
| `PATCH /v1/org/quotas` | `401` | `401` | `403` | `403` | `200` / `400` | Admin updates per-org quotas & rate limits |
| `GET /v1/audit-logs` | `401` | `401` | `403` | `403` | `200` | Cursor-paginated org audit trail |
| `GET /metrics` | `200` | `200` | `200` | `200` | `200` | Prometheus scrape endpoint |
