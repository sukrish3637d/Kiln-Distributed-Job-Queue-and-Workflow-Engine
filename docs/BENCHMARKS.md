# Kiln Benchmarks

Generated: `2027-01-02T05:56:03.679615+00:00` via [`benchmarks/bench_kiln.py`](../benchmarks/bench_kiln.py).

## Test Environment

| Component | Specification |
| --- | --- |
| OS | `Microsoft Windows 11 Home Single Language 10.0.26300 64-bit` |
| CPU | `AMD Ryzen 7 7435HS` (8C / 16T) |
| Memory | `15.82 GB` |
| Python | `3.12.10` |
| PostgreSQL | `PostgreSQL 16.16 on x86_64-pc-linux-musl, compiled by gcc (Alpine 15.2.0) 15.2.0, 64-bit` |
| Redis | `Redis 7.4.12` |
| Docker | `Docker version 29.10.1, build c48360f` |

## Methodology & Single-Host Caveats

- **Co-located single-host setup:** `kiln-api` (`uvicorn --http httptools`), `kiln-dispatch` (`grpc.aio`), worker OS subprocesses, PostgreSQL 16 (Docker), and Redis 7 (Docker) all share one local laptop CPU/NVMe/loopback stack. Treat these as reproducible single-host baseline numbers, not multi-node cluster ceiling capacity.
- **Clean isolation:** Each run bootstraps a fresh temporary org (`PATCH /v1/org/quotas` raised to `100,000 RPS / 200,000 burst`, `500,000 daily`, `200,000 active` jobs so measurement reflects real API/DB/gRPC work rather than artificial HTTP `429` throttling) and deletes the temporary org (`ON DELETE CASCADE`) on exit.
- **Warm-up & subprocess barriers:** Workload A warms up with 50 single requests and 5 batches before timing. Workload B seeds all pending jobs via `POST /v1/jobs:batch`, waits until all `N` OS subprocesses finish importing Python/gRPC and write ready signals, then releases a shared barrier (`go.flag`).

## Workload A — API Enqueue Throughput (Single vs. Batch=50)

| Mode | Concurrency | Requests | Jobs | Duration (s) | Req/s | Jobs/s | p50 (ms) | p95 (ms) | p99 (ms) | Errors |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Single (`POST /v1/jobs`) | 20 | 2,000 | 2,000 | 15.560 | 128.53 | 128.53 | 147.51 | 190.26 | 366.79 | 0 |
| Batch=50 (`POST /v1/jobs:batch`) | 10 | 200 | 10,000 | 2.556 | 78.24 | **3911.94** | 119.67 | 174.19 | 192.40 | 0 |

## Workload B — Subprocess Worker Scaling Curve (1 / 2 / 4 Workers)

Each worker process runs `kiln_sdk.Worker` with `concurrency=8` draining `1,200` no-op jobs per run:

| Workers | Jobs | Drain Time (s) | Throughput (jobs/s) | Speedup vs 1W | Efficiency | Claim-to-Complete p50 / p95 / p99 (ms) |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1,200 | 68.947 | 17.40 | 1.00x | 100.0% | 217.45 / 310.58 / 390.49 |
| 2 | 1,200 | 68.370 | 17.55 | 1.01x | 50.4% | 405.39 / 599.63 / 673.98 |
| 4 | 1,200 | 71.437 | 16.80 | 0.97x | 24.1% | 821.80 / 1165.82 / 1519.71 |

```text
1 worker(s) | ####################################     17.4 jobs/s (1.0x)
2 worker(s) | ####################################     17.6 jobs/s (1.01x)
4 worker(s) | ##################################       16.8 jobs/s (0.97x)
```

## Workload C — Pickup Latency (Redis Wake-Ups vs. Polling Fallback)

Sequential trickle of `40` single jobs against 1 idle worker (`concurrency=1`):

| Mode | Jobs | Enqueue-to-Claim p50 / p95 / p99 (ms) | Enqueue-to-Complete p50 / p95 / p99 (ms) |
| --- | ---: | ---: | ---: |
| Redis Wake-Ups (`redis://localhost:6379`) | 40 | 9.91 / 1012.40 / 1013.26 | 106.88 / 1130.00 / 1132.52 |
| Polling Fallback (`claim_poll_interval_s=1.0`, unreachable Redis) | 40 | 1503.28 / 1510.67 / 1512.20 | 1595.78 / 1603.15 / 1613.02 |

## `k6` Load Test (`benchmarks/api_enqueue_k6.js`)

Runner: `docker (grafana/k6:latest)`

| Mode | VUs | Duration (s) | Requests | Jobs | Req/s | Jobs/s | p50 / p95 / p99 (ms) | Error % |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `single` | 20 | 15.054 | 1,821 | 1,821 | 120.97 | 120.97 | 151.88 / 203.17 / 746.36 | 0.0000% |
| `batch` (`50`) | 10 | 15.093 | 1,053 | 52,650 | 69.77 | **3488.32** | 137.40 / 191.45 / 226.28 | 0.0000% |

```text
/\      Grafana   /‾‾/  
    /\  /  \     |\  __   /  /   
   /  \/    \    | |/ /  /   ‾‾\ 
  /          \   |   (  |  (‾)  |
 / __________ \  |_|\_\  \_____/ 


     execution: local
        script: /bench/api_enqueue_k6.js
        output: -

     scenarios: (100.00%) 1 scenario, 20 max VUs, 45s max duration (incl. graceful stop):
              * default: 20 looping VUs for 15s (gracefulStop: 30s)


running (01.0s), 20/20 VUs, 100 complete and 0 interrupted iterations
default   [   7% ] 20 VUs  01.0s/15s

running (02.0s), 20/20 VUs, 221 complete and 0 interrupted iterations
default   [  13% ] 20 VUs  02.0s/15s

running (03.0s), 20/20 VUs, 302 complete and 0 interrupted iterations
default   [  20% ] 20 VUs  03.0s/15s

running (04.0s), 20/20 VUs, 364 complete and 0 interrupted iterations
default   [  27% ] 20 VUs  04.0s/15s

running (05.0s), 20/20 VUs, 467 complete and 0 interrupted iterations
default   [  33% ] 20 VUs  05.0s/15s

running (06.0s), 20/20 VUs, 606 complete and 0 interrupted iterations
default   [  40% ] 20 VUs  06.0s/15s

running (07.0s), 20/20 VUs, 731 complete and 0 interrupted iterations
default   [  47% ] 20 VUs  07.0s/15s

running (08.0s), 20/20 VUs, 871 complete and 0 interrupted iterations
default   [  53% ] 20 VUs  08.0s/15s

running (09.0s), 20/20 VUs, 1012 complete and 0 interrupted iterations
default   [  60% ] 20 VUs  09.0s/15s

running (10.0s), 20/20 VUs, 1137 complete and 0 interrupted iterations
default   [  67% ] 20 VUs  10.0s/15s

running (11.0s), 20/20 VUs, 1272 complete and 0 interrupted iterations
default   [  73% ] 20 VUs  11.0s/15s

running (12.0s), 20/20 VUs, 1413 complete and 0 interrupted iterations
default   [  80% ] 20 VUs  12.0s/15s

running (13.0s), 20/20 VUs, 1534 complete and 0 interrupted iterations
default   [  87% ] 20 VUs  13.0s/15s

running (14.0s), 20/20 VUs, 1674 complete and 0 interrupted iterations
default   [  93% ] 20 VUs  14.0s/15s

running (15.0s), 20/20 VUs, 1800 complete and 0 interrupted iterations
default   [ 100% ] 20 VUs  15.0s/15s
=== Kiln k6 Summary (mode=single, vus=20, duration=15.05s) ===
  requests:  1821 (120.97 req/s)
  enqueued:  1821 (120.97 jobs/s)
  latency:   p50=151.88ms  p95=203.17ms  p99=746.36ms
  errors:    0 (0.0000%)
K6_JSON_SUMMARY={"mode":"single","vus":20,"duration_s":15.054,"batch_size":1,"total_requests":1821,"requests_per_sec":120.97,"total_jobs":1821,"jobs_per_sec":120.97,"latency_ms":{"p50":151.88,"p95":203.17,"p99":746.36},"errors":0,"error_rate_pct":0}

running (15.1s), 00/20 VUs, 1821 complete and 0 interrupted iterations
default ✓ [ 100% ] 20 VUs  15s

/\      Grafana   /‾‾/  
    /\  /  \     |\  __   /  /   
   /  \/    \    | |/ /  /   ‾‾\ 
  /          \   |   (  |  (‾)  |
 / __________ \  |_|\_\  \_____/ 


     execution: local
        script: /bench/api_enqueue_k6.js
        output: -

     scenarios: (100.00%) 1 scenario, 10 max VUs, 45s max duration (incl. graceful stop):
              * default: 10 looping VUs for 15s (gracefulStop: 30s)


running (01.0s), 10/10 VUs, 64 complete and 0 interrupted iterations
default   [   7% ] 10 VUs  01.0s/15s

running (02.0s), 10/10 VUs, 142 complete and 0 interrupted iterations
default   [  13% ] 10 VUs  02.0s/15s

running (03.0s), 10/10 VUs, 216 complete and 0 interrupted iterations
default   [  20% ] 10 VUs  03.0s/15s

running (04.0s), 10/10 VUs, 287 complete and 0 interrupted iterations
default   [  27% ] 10 VUs  04.0s/15s

running (05.0s), 10/10 VUs, 360 complete and 0 interrupted iterations
default   [  33% ] 10 VUs  05.0s/15s

running (06.0s), 10/10 VUs, 424 complete and 0 interrupted iterations
default   [  40% ] 10 VUs  06.0s/15s

running (07.0s), 10/10 VUs, 483 complete and 0 interrupted iterations
default   [  47% ] 10 VUs  07.0s/15s

running (08.0s), 10/10 VUs, 552 complete and 0 interrupted iterations
default   [  53% ] 10 VUs  08.0s/15s

running (09.0s), 10/10 VUs, 629 complete and 0 interrupted iterations
default   [  60% ] 10 VUs  09.0s/15s

running (10.0s), 10/10 VUs, 694 complete and 0 interrupted iterations
default   [  67% ] 10 VUs  10.0s/15s

running (11.0s), 10/10 VUs, 765 complete and 0 interrupted iterations
default   [  73% ] 10 VUs  11.0s/15s

running (12.0s), 10/10 VUs, 840 complete and 0 interrupted iterations
default   [  80% ] 10 VUs  12.0s/15s

running (13.0s), 10/10 VUs, 907 complete and 0 interrupted iterations
default   [  87% ] 10 VUs  13.0s/15s

running (14.0s), 10/10 VUs, 969 complete and 0 interrupted iterations
default   [  93% ] 10 VUs  14.0s/15s

running (15.0s), 10/10 VUs, 1043 complete and 0 interrupted iterations
default   [ 100% ] 10 VUs  15.0s/15s
=== Kiln k6 Summary (mode=batch, vus=10, duration=15.09s) ===
  requests:  1053 (69.77 req/s)
  enqueued:  52650 (3488.32 jobs/s)
  latency:   p50=137.40ms  p95=191.45ms  p99=226.28ms
  errors:    0 (0.0000%)
K6_JSON_SUMMARY={"mode":"batch","vus":10,"duration_s":15.093,"batch_size":50,"total_requests":1053,"requests_per_sec":69.77,"total_jobs":52650,"jobs_per_sec":3488.32,"latency_ms":{"p50":137.4,"p95":191.45,"p99":226.28},"errors":0,"error_rate_pct":0}

running (15.1s), 00/10 VUs, 1053 complete and 0 interrupted iterations
default ✓ [ 100% ] 10 VUs  15s
```

## Stage 5 Optimization Cross-Reference

- SQL query plans & buffer usage across `25,000` seeded rows + `1,000`-step DAG: [`docs/EXPLAIN_PLANS.md`](./EXPLAIN_PLANS.md).
- Incremental DAG advancement reduced per-completion workflow SQL read time from **2.059 ms** (`shared hit=293`) to **0.556 ms** combined across targeted indexed/GIN queries (`get_step_children_with_jobs.sql`, `get_workflow_steps_by_keys.sql`, `get_workflow_rollup_stats.sql`), and improved the integration 1,000-step DAG benchmark from **115.188s** (Step 5.1) to **100.594s** (Step 5.2).
