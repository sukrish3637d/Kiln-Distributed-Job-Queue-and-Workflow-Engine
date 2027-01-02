# Kiln Benchmarks

Reproducible local performance harness measuring API enqueue throughput, subprocess worker scaling, Redis vs. polling pickup latency, and `k6` load generation.

## Prerequisites

Start PostgreSQL 16 and Redis 7 and ensure migrations are at `head`:

```bash
docker compose -f deploy/compose/docker-compose.yml up -d --wait postgres redis
uv run --no-sync alembic -c alembic.ini upgrade head
```

## Run Full Benchmark Suite (Python + k6)

Boots ephemeral `kiln-api` and `kiln-dispatch` processes, creates and raises quotas on a temporary benchmark org, executes Workloads A, B, C, and `k6` (`grafana/k6` or local `k6`), writes `benchmarks/results.json` and `docs/BENCHMARKS.md`, and deletes the temporary org (`ON DELETE CASCADE`):

```bash
uv run --no-sync python benchmarks/bench_kiln.py
```

Options:

- `--quick`: shorter smoke benchmark counts/durations
- `--skip-k6`: run only Python workloads (A, B, C)
- `--output <path>`: override JSON output path (default `benchmarks/results.json`)
- `--markdown <path>`: override Markdown report path (default `docs/BENCHMARKS.md`)

## Run `k6` Standalone

With `kiln-api` running and a benchmark API key set:

```bash
k6 run -e KILN_BASE_URL=http://127.0.0.1:8000 -e KILN_API_KEY=<key> -e MODE=single -e VUS=20 -e DURATION=15s benchmarks/api_enqueue_k6.js
k6 run -e KILN_BASE_URL=http://127.0.0.1:8000 -e KILN_API_KEY=<key> -e MODE=batch -e BATCH_SIZE=50 -e VUS=10 -e DURATION=15s benchmarks/api_enqueue_k6.js
```
