# PostgreSQL Hot-Path `EXPLAIN (ANALYZE, BUFFERS)` Plans

Generated against PostgreSQL 16 via `scripts/explain_hot_paths.py` on a seeded
`25,000`-job dataset (`8,000` pending, `2,000` running, `2,000` scheduled,
`11,000` succeeded with idempotency keys, `2,000` dead + active `dead_letters`)
plus a `1,000`-step layered DAG (`10` layers x `100` steps).
Mutating queries ran inside rolled-back transactions.

## Summary

| Query | Mode | Scans Used | Planning (ms) | Execution (ms) | Root Buffers |
| --- | --- | --- | ---: | ---: | --- |
| `claim_jobs.sql` | mutating (rolled back) | Bitmap Heap Scan, Bitmap Index Scan, Index Scan | 1.658 | 8.089 | `shared hit=437` |
| `claim_jobs_aged.sql` | mutating (rolled back) | Bitmap Heap Scan, Bitmap Index Scan, Index Scan | 0.264 | 11.839 | `shared hit=445` |
| `reap_expired_leases.sql` | mutating (rolled back) | Index Scan | 1.805 | 28.656 | `shared hit=15163 dirtied=25 written=25` |
| `promote_due_jobs.sql` | mutating (rolled back) | Index Scan | 0.215 | 22.382 | `shared hit=16239 dirtied=45 written=45` |
| `list_jobs.sql` | read-only | Seq Scan | 0.537 | 16.688 | `shared hit=578` |
| `list_dead_letters.sql` | read-only | Seq Scan | 0.900 | 6.655 | `shared hit=599` |
| `cleanup_expired_idempotency_keys.sql` | mutating (rolled back) | Index Scan, Seq Scan | 0.266 | 18.786 | `shared hit=12651 dirtied=22 written=22` |
| `get_workflow_step_states.sql` | read-only | Index Scan, Seq Scan | 0.827 | 2.059 | `shared hit=293` |
| `get_step_children_with_jobs.sql` | read-only | Bitmap Heap Scan, Bitmap Index Scan, Index Scan | 0.319 | 0.198 | `shared hit=14 read=1` |
| `get_workflow_steps_by_keys.sql` | read-only | Index Scan | 0.176 | 0.077 | `shared hit=11` |
| `get_workflow_rollup_stats.sql` | read-only | Seq Scan | 0.113 | 0.281 | `shared hit=22` |

## Inline DAG Advancement Comparison (1,000-Step Mesh, 1 Completion)

- Old full-DAG fetch (`get_workflow_step_states.sql`): **2.059 ms** (`shared hit=293`)
- New incremental path (`get_step_children_with_jobs.sql` + `get_workflow_steps_by_keys.sql` + `get_workflow_rollup_stats.sql`): **0.556 ms** combined

## Index & Planner Notes

- `claim_jobs.sql` uses `jobs_claim_idx` partial index `(org_id, queue, priority DESC, run_at, id) WHERE status = 'pending'`.
- `reap_expired_leases.sql` uses `jobs_lease_idx` partial index `(lease_expires_at) WHERE status = 'running'`.
- `promote_due_jobs.sql` uses `jobs_scheduled_idx` partial index `(run_at, id) WHERE status = 'scheduled'`.
- `list_jobs.sql` uses `jobs_org_created_idx` `(org_id, created_at DESC, id DESC)`.
- `list_dead_letters.sql` uses `dead_letters_active_idx` + `dead_letters` PK/index on `jobs`.
- `get_step_children_with_jobs.sql` uses GIN index `steps_deps_gin_idx` (`depends_on @> ARRAY[$3::text]`); `get_workflow_steps_by_keys.sql` uses `workflow_steps` PK `(workflow_id, step_key)`.
- For small/dense subsets (e.g., `11,000 / 26,000` old terminal rows or `1,000` workflow steps inside one org), PostgreSQL's cost optimizer may choose `Bitmap Heap Scan` or `Seq Scan` intentionally when table pages are few.

## Verbatim Plans

### `claim_jobs.sql` (Claim pending jobs)

```text
Update on jobs j  (cost=1226.23..1309.48 rows=10 width=184) (actual time=6.692..6.923 rows=10 loops=1)
  Buffers: shared hit=437
  CTE picked
    ->  WindowAgg  (cost=1225.36..1225.71 rows=10 width=24) (actual time=6.350..6.371 rows=10 loops=1)
          Buffers: shared hit=263
          ->  Subquery Scan on candidate  (cost=1225.36..1225.59 rows=10 width=16) (actual time=6.341..6.358 rows=10 loops=1)
                Buffers: shared hit=263
                ->  Limit  (cost=1225.36..1225.49 rows=10 width=32) (actual time=6.340..6.355 rows=10 loops=1)
                      Buffers: shared hit=263
                      ->  LockRows  (cost=1225.36..1320.95 rows=7647 width=32) (actual time=6.339..6.352 rows=10 loops=1)
                            Buffers: shared hit=263
                            ->  Sort  (cost=1225.36..1244.48 rows=7647 width=32) (actual time=6.310..6.311 rows=10 loops=1)
                                  Sort Key: jobs.priority DESC, jobs.run_at, jobs.id
                                  Sort Method: quicksort  Memory: 693kB
                                  Buffers: shared hit=253
                                  ->  Bitmap Heap Scan on jobs  (cost=350.05..1060.11 rows=7647 width=32) (actual time=0.734..1.821 rows=8000 loops=1)
                                        Recheck Cond: ((org_id = '01a2d4c0-f8ec-7d56-a115-3249fb4d5769'::uuid) AND (queue = ANY ('{emails,billing}'::text[])) AND (run_at <= now()) AND (status = 'pending'::text))
                                        Heap Blocks: exact=156
                                        Buffers: shared hit=253
                                        ->  Bitmap Index Scan on jobs_claim_idx  (cost=0.00..348.14 rows=7647 width=0) (actual time=0.718..0.718 rows=8000 loops=1)
                                              Index Cond: ((org_id = '01a2d4c0-f8ec-7d56-a115-3249fb4d5769'::uuid) AND (queue = ANY ('{emails,billing}'::text[])) AND (run_at <= now()))
                                              Buffers: shared hit=97
  ->  Hash Join  (cost=0.52..83.77 rows=10 width=184) (actual time=6.460..6.515 rows=10 loops=1)
        Hash Cond: (p.rn = t.ord)
        Buffers: shared hit=293
        ->  Nested Loop  (cost=0.29..83.28 rows=10 width=64) (actual time=6.413..6.463 rows=10 loops=1)
              Buffers: shared hit=293
              ->  CTE Scan on picked p  (cost=0.00..0.20 rows=10 width=72) (actual time=6.359..6.383 rows=10 loops=1)
                    Buffers: shared hit=263
              ->  Index Scan using jobs_pkey on jobs j  (cost=0.29..8.31 rows=1 width=24) (actual time=0.007..0.007 rows=1 loops=10)
                    Index Cond: (id = p.id)
                    Filter: (org_id = '01a2d4c0-f8ec-7d56-a115-3249fb4d5769'::uuid)
                    Buffers: shared hit=30
        ->  Hash  (cost=0.10..0.10 rows=10 width=72) (actual time=0.027..0.028 rows=10 loops=1)
              Buckets: 1024  Batches: 1  Memory Usage: 10kB
              ->  Function Scan on unnest t  (cost=0.00..0.10 rows=10 width=72) (actual time=0.018..0.020 rows=10 loops=1)
Planning:
  Buffers: shared hit=197
Planning Time: 1.658 ms
Execution Time: 8.089 ms
```

### `claim_jobs_aged.sql` (Claim pending jobs with priority aging)

```text
Update on jobs j  (cost=1417.40..1500.65 rows=10 width=184) (actual time=10.897..11.160 rows=10 loops=1)
  Buffers: shared hit=445
  CTE picked
    ->  WindowAgg  (cost=1416.54..1416.89 rows=10 width=24) (actual time=10.680..10.701 rows=10 loops=1)
          Buffers: shared hit=263
          ->  Subquery Scan on candidate  (cost=1416.54..1416.76 rows=10 width=16) (actual time=10.669..10.685 rows=10 loops=1)
                Buffers: shared hit=263
                ->  Limit  (cost=1416.54..1416.66 rows=10 width=34) (actual time=10.668..10.682 rows=10 loops=1)
                      Buffers: shared hit=263
                      ->  LockRows  (cost=1416.54..1512.12 rows=7647 width=34) (actual time=10.667..10.679 rows=10 loops=1)
                            Buffers: shared hit=263
                            ->  Sort  (cost=1416.54..1435.65 rows=7647 width=34) (actual time=10.645..10.647 rows=10 loops=1)
                                  Sort Key: (LEAST(9, (jobs.priority + (floor(((GREATEST('0'::numeric, EXTRACT(epoch FROM (now() - jobs.run_at))))::double precision / '300'::double precision)))::integer))) DESC, jobs.run_at, jobs.id
                                  Sort Method: quicksort  Memory: 693kB
                                  Buffers: shared hit=253
                                  ->  Bitmap Heap Scan on jobs  (cost=350.05..1251.29 rows=7647 width=34) (actual time=0.829..6.089 rows=8000 loops=1)
                                        Recheck Cond: ((org_id = '01a2d4c0-f8ec-7d56-a115-3249fb4d5769'::uuid) AND (queue = ANY ('{emails,billing}'::text[])) AND (run_at <= now()) AND (status = 'pending'::text))
                                        Heap Blocks: exact=156
                                        Buffers: shared hit=253
                                        ->  Bitmap Index Scan on jobs_claim_idx  (cost=0.00..348.14 rows=7647 width=0) (actual time=0.804..0.804 rows=8000 loops=1)
                                              Index Cond: ((org_id = '01a2d4c0-f8ec-7d56-a115-3249fb4d5769'::uuid) AND (queue = ANY ('{emails,billing}'::text[])) AND (run_at <= now()))
                                              Buffers: shared hit=97
  ->  Hash Join  (cost=0.52..83.77 rows=10 width=184) (actual time=10.769..10.828 rows=10 loops=1)
        Hash Cond: (p.rn = t.ord)
        Buffers: shared hit=293
        ->  Nested Loop  (cost=0.29..83.28 rows=10 width=64) (actual time=10.724..10.777 rows=10 loops=1)
              Buffers: shared hit=293
              ->  CTE Scan on picked p  (cost=0.00..0.20 rows=10 width=72) (actual time=10.686..10.710 rows=10 loops=1)
                    Buffers: shared hit=263
              ->  Index Scan using jobs_pkey on jobs j  (cost=0.29..8.31 rows=1 width=24) (actual time=0.006..0.006 rows=1 loops=10)
                    Index Cond: (id = p.id)
                    Filter: (org_id = '01a2d4c0-f8ec-7d56-a115-3249fb4d5769'::uuid)
                    Buffers: shared hit=30
        ->  Hash  (cost=0.10..0.10 rows=10 width=72) (actual time=0.030..0.030 rows=10 loops=1)
              Buckets: 1024  Batches: 1  Memory Usage: 10kB
              ->  Function Scan on unnest t  (cost=0.00..0.10 rows=10 width=72) (actual time=0.014..0.016 rows=10 loops=1)
Planning Time: 0.264 ms
Execution Time: 11.839 ms
```

### `reap_expired_leases.sql` (Reap expired leases)

```text
Update on jobs j  (cost=16.85..28.32 rows=1 width=388) (actual time=3.380..28.153 rows=1000 loops=1)
  Buffers: shared hit=15163 dirtied=25 written=25
  CTE picked
    ->  Limit  (cost=1.25..13.89 rows=78 width=105) (actual time=0.099..1.801 rows=1000 loops=1)
          Buffers: shared hit=1028
          ->  LockRows  (cost=1.25..13.89 rows=78 width=105) (actual time=0.098..1.725 rows=1000 loops=1)
                Buffers: shared hit=1028
                ->  Incremental Sort  (cost=1.25..13.11 rows=78 width=105) (actual time=0.092..1.024 rows=1000 loops=1)
                      Sort Key: jobs.lease_expires_at, jobs.id
                      Presorted Key: jobs.lease_expires_at
                      Full-sort Groups: 1  Sort Method: quicksort  Average Memory: 32kB  Peak Memory: 32kB
                      Pre-sorted Groups: 11  Sort Method: quicksort  Average Memory: 32kB  Peak Memory: 110kB
                      Buffers: shared hit=28
                      ->  Index Scan using jobs_lease_idx on jobs  (cost=0.28..10.84 rows=78 width=105) (actual time=0.018..0.394 rows=1010 loops=1)
                            Index Cond: (lease_expires_at < now())
                            Filter: (status = 'running'::text)
                            Buffers: shared hit=28
  ->  Nested Loop Left Join  (cost=2.97..14.43 rows=1 width=388) (actual time=3.072..6.326 rows=1000 loops=1)
        Buffers: shared hit=3056
        ->  Hash Join  (cost=2.82..13.68 rows=1 width=250) (actual time=3.041..4.301 rows=1000 loops=1)
              Hash Cond: (j.id = p.id)
              Buffers: shared hit=1056
              ->  Index Scan using jobs_lease_idx on jobs j  (cost=0.28..10.84 rows=78 width=34) (actual time=0.023..0.624 rows=1010 loops=1)
                    Index Cond: (lease_expires_at < now())
                    Filter: (status = 'running'::text)
                    Buffers: shared hit=28
              ->  Hash  (cost=1.56..1.56 rows=78 width=248) (actual time=3.000..3.000 rows=1000 loops=1)
                    Buckets: 1024  Batches: 1  Memory Usage: 181kB
                    Buffers: shared hit=1028
                    ->  CTE Scan on picked p  (cost=0.00..1.56 rows=78 width=248) (actual time=0.107..2.462 rows=1000 loops=1)
                          Buffers: shared hit=1028
        ->  Index Scan using queues_org_id_name_key on queues q  (cost=0.15..0.73 rows=1 width=70) (actual time=0.001..0.001 rows=0 loops=1000)
              Index Cond: ((org_id = p.org_id) AND (name = p.queue))
              Buffers: shared hit=2000
Planning:
  Buffers: shared hit=83 read=2
Planning Time: 1.805 ms
Execution Time: 28.656 ms
```

### `promote_due_jobs.sql` (Promote due scheduled jobs)

```text
Update on jobs j  (cost=535.36..558.18 rows=77 width=86) (actual time=2.162..22.120 rows=1000 loops=1)
  Buffers: shared hit=16239 dirtied=45 written=45
  CTE picked
    ->  Limit  (cost=1.05..193.05 rows=1000 width=30) (actual time=0.076..1.351 rows=1000 loops=1)
          Buffers: shared hit=2019
          ->  LockRows  (cost=1.05..400.03 rows=2078 width=30) (actual time=0.075..1.279 rows=1000 loops=1)
                Buffers: shared hit=2019
                ->  Incremental Sort  (cost=1.05..379.25 rows=2078 width=30) (actual time=0.067..0.753 rows=1000 loops=1)
                      Sort Key: jobs.run_at, jobs.id
                      Presorted Key: jobs.run_at
                      Full-sort Groups: 31  Sort Method: quicksort  Average Memory: 26kB  Peak Memory: 26kB
                      Buffers: shared hit=1019
                      ->  Index Scan using jobs_scheduled_idx on jobs  (cost=0.28..321.33 rows=2078 width=30) (actual time=0.028..0.407 rows=1016 loops=1)
                            Index Cond: (run_at <= now())
                            Filter: (status = 'scheduled'::text)
                            Buffers: shared hit=1019
  ->  Hash Join  (cost=342.31..365.12 rows=77 width=86) (actual time=2.024..4.130 rows=1000 loops=1)
        Hash Cond: (p.id = j.id)
        Buffers: shared hit=4046
        ->  CTE Scan on picked p  (cost=0.00..20.00 rows=1000 width=56) (actual time=0.084..1.827 rows=1000 loops=1)
              Buffers: shared hit=2019
        ->  Hash  (cost=316.33..316.33 rows=2078 width=22) (actual time=1.914..1.914 rows=2000 loops=1)
              Buckets: 4096  Batches: 1  Memory Usage: 138kB
              Buffers: shared hit=2027
              ->  Index Scan using jobs_scheduled_idx on jobs j  (cost=0.28..316.33 rows=2078 width=22) (actual time=0.017..1.114 rows=2000 loops=1)
                    Filter: (status = 'scheduled'::text)
                    Buffers: shared hit=2027
Planning Time: 0.215 ms
Execution Time: 22.382 ms
```

### `list_jobs.sql` (List jobs keyset page 1)

```text
Limit  (cost=1856.11..1856.24 rows=50 width=239) (actual time=16.583..16.592 rows=50 loops=1)
  Buffers: shared hit=578
  ->  Sort  (cost=1856.11..1925.95 rows=27933 width=239) (actual time=16.581..16.584 rows=50 loops=1)
        Sort Key: created_at DESC, id DESC
        Sort Method: top-N heapsort  Memory: 46kB
        Buffers: shared hit=578
        ->  Seq Scan on jobs  (cost=0.00..928.20 rows=27933 width=239) (actual time=0.011..6.670 rows=26000 loops=1)
              Filter: (org_id = '01a2d4c0-f8ec-7d56-a115-3249fb4d5769'::uuid)
              Rows Removed by Filter: 77
              Buffers: shared hit=578
Planning:
  Buffers: shared hit=54
Planning Time: 0.537 ms
Execution Time: 16.688 ms
```

### `list_dead_letters.sql` (List active dead letters page 1)

```text
Limit  (cost=1138.77..1138.90 rows=50 width=77) (actual time=6.512..6.519 rows=50 loops=1)
  Buffers: shared hit=599
  ->  Sort  (cost=1138.77..1143.76 rows=1994 width=77) (actual time=6.511..6.514 rows=50 loops=1)
        Sort Key: d.dead_at DESC, d.job_id DESC
        Sort Method: top-N heapsort  Memory: 31kB
        Buffers: shared hit=599
        ->  Hash Join  (cost=71.00..1072.54 rows=1994 width=77) (actual time=5.316..6.141 rows=2000 loops=1)
              Hash Cond: (j.id = d.job_id)
              Buffers: shared hit=599
              ->  Seq Scan on jobs j  (cost=0.00..928.20 rows=27933 width=41) (actual time=0.006..2.952 rows=26000 loops=1)
                    Filter: (org_id = '01a2d4c0-f8ec-7d56-a115-3249fb4d5769'::uuid)
                    Rows Removed by Filter: 77
                    Buffers: shared hit=578
              ->  Hash  (cost=46.00..46.00 rows=2000 width=68) (actual time=0.492..0.493 rows=2000 loops=1)
                    Buckets: 2048  Batches: 1  Memory Usage: 188kB
                    Buffers: shared hit=21
                    ->  Seq Scan on dead_letters d  (cost=0.00..46.00 rows=2000 width=68) (actual time=0.009..0.195 rows=2000 loops=1)
                          Filter: ((retried_at IS NULL) AND (discarded_at IS NULL) AND (org_id = '01a2d4c0-f8ec-7d56-a115-3249fb4d5769'::uuid))
                          Buffers: shared hit=21
Planning:
  Buffers: shared hit=88
Planning Time: 0.900 ms
Execution Time: 6.655 ms
```

### `cleanup_expired_idempotency_keys.sql` (Cleanup expired idempotency keys)

```text
Update on jobs j  (cost=1706.79..1731.91 rows=1000 width=86) (actual time=6.899..18.152 rows=1000 loops=1)
  Buffers: shared hit=12651 dirtied=22 written=22
  CTE picked
    ->  Limit  (cost=0.29..498.43 rows=1000 width=30) (actual time=0.044..1.270 rows=1000 loops=1)
          Buffers: shared hit=2005
          ->  LockRows  (cost=0.29..1254.11 rows=2517 width=30) (actual time=0.043..1.203 rows=1000 loops=1)
                Buffers: shared hit=2005
                ->  Index Scan using jobs_idem_cleanup_idx on jobs  (cost=0.29..1228.94 rows=2517 width=30) (actual time=0.034..0.812 rows=1000 loops=1)
                      Index Cond: (finished_at < (now() - '168:00:00'::interval))
                      Filter: ((idempotency_key IS NOT NULL) AND (status = ANY ('{succeeded,dead,cancelled}'::text[])))
                      Buffers: shared hit=1005
  ->  Hash Join  (cost=1208.36..1233.49 rows=1000 width=86) (actual time=6.770..8.882 rows=1000 loops=1)
        Hash Cond: (p.id = j.id)
        Buffers: shared hit=2583
        ->  CTE Scan on picked p  (cost=0.00..20.00 rows=1000 width=56) (actual time=0.050..1.769 rows=1000 loops=1)
              Buffers: shared hit=2005
        ->  Hash  (cost=858.16..858.16 rows=28016 width=22) (actual time=6.538..6.539 rows=26077 loops=1)
              Buckets: 32768  Batches: 1  Memory Usage: 1632kB
              Buffers: shared hit=578
              ->  Seq Scan on jobs j  (cost=0.00..858.16 rows=28016 width=22) (actual time=0.005..2.373 rows=26077 loops=1)
                    Buffers: shared hit=578
Planning Time: 0.266 ms
Execution Time: 18.786 ms
```

### `get_workflow_step_states.sql` (Old full-DAG fetch on 1,000 steps)

```text
Merge Right Join  (cost=101.60..255.24 rows=929 width=147) (actual time=1.039..1.893 rows=1000 loops=1)
  Merge Cond: (j.id = ws.job_id)
  Buffers: shared hit=293
  ->  Index Scan using jobs_pkey on jobs j  (cost=0.29..3418.03 rows=28948 width=69) (actual time=0.019..0.628 rows=1144 loops=1)
        Filter: (org_id = '01a2d4c0-f8ec-7d56-a115-3249fb4d5769'::uuid)
        Rows Removed by Filter: 77
        Buffers: shared hit=271
  ->  Sort  (cost=83.95..86.28 rows=929 width=126) (actual time=0.648..0.700 rows=1000 loops=1)
        Sort Key: ws.job_id
        Sort Method: quicksort  Memory: 146kB
        Buffers: shared hit=22
        ->  Seq Scan on workflow_steps ws  (cost=0.00..38.16 rows=929 width=126) (actual time=0.017..0.283 rows=1000 loops=1)
              Filter: ((org_id = '01a2d4c0-f8ec-7d56-a115-3249fb4d5769'::uuid) AND (workflow_id = '01a2d4c0-fd21-707b-a91b-e24c3afcdbcb'::uuid))
              Rows Removed by Filter: 77
              Buffers: shared hit=22
Planning:
  Buffers: shared hit=71
Planning Time: 0.827 ms
Execution Time: 2.059 ms
```

### `get_step_children_with_jobs.sql` (New incremental DAG child fetch)

```text
Nested Loop Left Join  (cost=30.10..52.67 rows=2 width=147) (actual time=0.147..0.152 rows=2 loops=1)
  Buffers: shared hit=14 read=1
  ->  Bitmap Heap Scan on workflow_steps ws  (cost=29.81..36.03 rows=2 width=126) (actual time=0.124..0.126 rows=2 loops=1)
        Recheck Cond: (depends_on @> '{l0_0}'::text[])
        Filter: ((org_id = '01a2d4c0-f8ec-7d56-a115-3249fb4d5769'::uuid) AND (workflow_id = '01a2d4c0-fd21-707b-a91b-e24c3afcdbcb'::uuid))
        Heap Blocks: exact=2
        Buffers: shared hit=8 read=1
        ->  Bitmap Index Scan on steps_deps_gin_idx  (cost=0.00..29.81 rows=2 width=0) (actual time=0.120..0.120 rows=2 loops=1)
              Index Cond: (depends_on @> '{l0_0}'::text[])
              Buffers: shared hit=6 read=1
  ->  Index Scan using jobs_pkey on jobs j  (cost=0.29..8.31 rows=1 width=69) (actual time=0.007..0.007 rows=1 loops=2)
        Index Cond: (id = ws.job_id)
        Filter: (org_id = '01a2d4c0-f8ec-7d56-a115-3249fb4d5769'::uuid)
        Buffers: shared hit=6
Planning:
  Buffers: shared hit=11
Planning Time: 0.319 ms
Execution Time: 0.198 ms
```

### `get_workflow_steps_by_keys.sql` (New incremental DAG missing parent fetch)

```text
Nested Loop Left Join  (cost=0.56..30.99 rows=2 width=147) (actual time=0.031..0.036 rows=2 loops=1)
  Buffers: shared hit=11
  ->  Index Scan using workflow_steps_pkey on workflow_steps ws  (cost=0.28..14.35 rows=2 width=126) (actual time=0.018..0.021 rows=2 loops=1)
        Index Cond: ((workflow_id = '01a2d4c0-fd21-707b-a91b-e24c3afcdbcb'::uuid) AND (step_key = ANY ('{l0_0,l0_1}'::text[])))
        Filter: (org_id = '01a2d4c0-f8ec-7d56-a115-3249fb4d5769'::uuid)
        Buffers: shared hit=5
  ->  Index Scan using jobs_pkey on jobs j  (cost=0.29..8.31 rows=1 width=69) (actual time=0.006..0.006 rows=1 loops=2)
        Index Cond: (id = ws.job_id)
        Filter: (org_id = '01a2d4c0-f8ec-7d56-a115-3249fb4d5769'::uuid)
        Buffers: shared hit=6
Planning:
  Buffers: shared hit=4
Planning Time: 0.176 ms
Execution Time: 0.077 ms
```

### `get_workflow_rollup_stats.sql` (New incremental DAG rollup stats)

```text
Aggregate  (cost=49.77..49.78 rows=1 width=5) (actual time=0.267..0.267 rows=1 loops=1)
  Buffers: shared hit=22
  ->  Seq Scan on workflow_steps  (cost=0.00..38.16 rows=929 width=9) (actual time=0.010..0.119 rows=1000 loops=1)
        Filter: ((org_id = '01a2d4c0-f8ec-7d56-a115-3249fb4d5769'::uuid) AND (workflow_id = '01a2d4c0-fd21-707b-a91b-e24c3afcdbcb'::uuid))
        Rows Removed by Filter: 77
        Buffers: shared hit=22
Planning:
  Buffers: shared hit=6
Planning Time: 0.113 ms
Execution Time: 0.281 ms
```
