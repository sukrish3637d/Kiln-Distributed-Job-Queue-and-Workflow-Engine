# Kiln on Kubernetes (Helm 3)

The Helm chart under [`deploy/helm/kiln`](../helm/kiln/Chart.yaml) is the single source of truth for Kubernetes manifests. Do not commit static rendered YAML copies alongside it—render manifests on demand with `helm template` so defaults cannot drift.

## Quickstart (`kind` / `k3d`)

1. Build and load the container image from the repository root:

```bash
docker build -t ghcr.io/your-org/kiln:1.0.0 .
kind load docker-image ghcr.io/your-org/kiln:1.0.0
```

2. Create the runtime Secret (PostgreSQL 16, Redis 7, and a high-entropy bootstrap token):

```bash
kubectl create namespace kiln
kubectl -n kiln create secret generic kiln-secrets \
  --from-literal=database-url='postgresql://kiln:<password>@postgres:5432/kiln' \
  --from-literal=redis-url='redis://redis:6379/0' \
  --from-literal=bootstrap-token="$(openssl rand -hex 24)"
```

3. Install the chart (runs the `alembic -c alembic.ini upgrade head` pre-install hook automatically):

```bash
helm upgrade --install kiln deploy/helm/kiln \
  --namespace kiln \
  --set existingSecret=kiln-secrets \
  --set image.repository=ghcr.io/your-org/kiln \
  --set image.tag=1.0.0
```

## Production Installation

Use [`deploy/helm/kiln/values-prod.yaml`](../helm/kiln/values-prod.yaml) as a starting point (`Ingress`, `NetworkPolicy`, `ServiceMonitor`, OpenTelemetry enabled, and PgBouncer session-mode separation):

```bash
helm upgrade --install kiln deploy/helm/kiln \
  --namespace kiln --create-namespace \
  -f deploy/helm/kiln/values-prod.yaml \
  --set image.repository=ghcr.io/<org>/kiln \
  --set image.tag=<release-tag>
```

Render manifests locally without cluster access:

```bash
helm template kiln deploy/helm/kiln -f deploy/helm/kiln/values-prod.yaml > /tmp/kiln.yaml
```

## Operational Guidance

### gRPC HTTP/2 Load Balancing (`kiln-dispatch`)

Kubernetes `ClusterIP` Services perform connection-level L4 load balancing, which pins long-lived HTTP/2 gRPC connections (such as `Worker` `Heartbeat` and `Claim` calls) to a single `kiln-dispatch` pod. Two supported patterns exist:

1. **Headless Service + client-side round-robin (default, `dispatch.service.headless=true`):** `kiln-dispatch` publishes pod A records (`clusterIP: None`). Point workers at `dns:///kiln-dispatch:50051` so `grpc.aio` distributes connections across pods.
2. **L7 gRPC Service Mesh / Proxy (`dispatch.service.headless=false`):** When using Linkerd, Istio, Envoy, or Cilium L7 HTTP/2 balancing, disable headless mode so traffic routes cleanly through the ClusterIP VIP per RPC.

### PgBouncer & PostgreSQL Advisory Locks (`kiln-scheduler`)

- `kiln-api`, `kiln-dispatch`, and Alembic migrations work cleanly through **PgBouncer transaction pooling** when `config.dbStatementCacheSize: 0` (disabling `asyncpg` server-side prepared statements).
- **`kiln-scheduler` uses session-level `pg_try_advisory_lock`** (`kiln/scheduler/leader.py`) and **MUST NOT** connect through transaction-mode PgBouncer. Point `scheduler.directDatabaseUrlSecretKey` at a direct PostgreSQL connection string or session-mode pool (`database-url-direct` in `values-prod.yaml`). Never attach an HPA to `kiln-scheduler`; `replicaCount: 2` runs active/standby leader election.
