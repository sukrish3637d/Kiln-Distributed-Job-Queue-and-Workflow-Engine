from __future__ import annotations

import argparse
import asyncio
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from uuid import UUID

import asyncpg
import orjson

from kiln.config import Settings
from kiln.queue.state import new_uuid7

_REPO_ROOT = Path(__file__).resolve().parent.parent
_SQL_DIR = _REPO_ROOT / "kiln" / "store" / "sql"

_EXEC_TIME_RE = re.compile(r"Execution Time:\s*([0-9.]+)\s*ms")
_PLAN_TIME_RE = re.compile(r"Planning Time:\s*([0-9.]+)\s*ms")
_BUFFERS_RE = re.compile(r"Buffers:\s*(.+)")
_SCAN_TYPE_RE = re.compile(
    r"(Index Only Scan|Index Scan|Bitmap Heap Scan|Bitmap Index Scan|Seq Scan)"
)


class _ExplainRollback(Exception):
    pass


@dataclass(frozen=True, slots=True)
class ExplainResult:
    name: str
    sql_file: str
    mutating: bool
    plan_lines: list[str]
    planning_ms: float | None
    execution_ms: float | None
    top_buffers: str
    scan_types: list[str]


def _jsonb_encoder(value: Any) -> str:
    return orjson.dumps(value).decode("utf-8")


def _jsonb_decoder(value: str) -> Any:
    return orjson.loads(value)


def _load_sql(name: str) -> str:
    text = (_SQL_DIR / name).read_text(encoding="utf-8").strip()
    return text.rstrip(";")


async def _seed_synthetic_data(
    conn: asyncpg.Connection,
    org_id: UUID,
) -> tuple[UUID, UUID, str]:
    """Seed 25,000 skewed jobs + 2,000 DLQ rows + a 1,000-step DAG for EXPLAIN plans."""
    await conn.execute(
        """
        INSERT INTO orgs (id, name, plan, quota_max_daily_jobs, quota_max_active_jobs)
        VALUES ($1, $2, 'pro', 1000000, 1000000)
        """,
        org_id,
        f"explain-hot-paths-{org_id.hex[:8]}",
    )

    # 8,000 pending jobs
    await conn.execute(
        """
        INSERT INTO jobs (id, org_id, queue, status, priority, payload, payload_meta, run_at)
        SELECT
            gen_random_uuid(),
            $1,
            CASE WHEN g % 2 = 0 THEN 'emails' ELSE 'billing' END,
            'pending',
            (g % 10)::smallint,
            '{"bench": true}'::jsonb,
            '{}'::jsonb,
            now() - ((g % 300) * interval '1 second')
        FROM generate_series(1, 8000) AS g
        """,
        org_id,
    )

    # 2,000 running jobs (1,000 expired leases, 1,000 active)
    await conn.execute(
        """
        INSERT INTO jobs (
            id, org_id, queue, status, priority, payload, payload_meta,
            attempts, max_attempts, worker_id, current_attempt_id, lease_expires_at
        )
        SELECT
            gen_random_uuid(),
            $1,
            'emails',
            'running',
            5,
            '{"running": true}'::jsonb,
            '{}'::jsonb,
            1,
            3,
            gen_random_uuid(),
            gen_random_uuid(),
            CASE
                WHEN g <= 1000 THEN now() - interval '120 seconds'
                ELSE now() + interval '60 seconds'
            END
        FROM generate_series(1, 2000) AS g
        """,
        org_id,
    )

    # 2,000 due scheduled jobs
    await conn.execute(
        """
        INSERT INTO jobs (id, org_id, queue, status, priority, payload, payload_meta, run_at)
        SELECT
            gen_random_uuid(),
            $1,
            'emails',
            'scheduled',
            5,
            '{"scheduled": true}'::jsonb,
            '{}'::jsonb,
            now() - ((g % 120) * interval '1 second')
        FROM generate_series(1, 2000) AS g
        """,
        org_id,
    )

    # 11,000 succeeded jobs with old finished_at + idempotency_key
    await conn.execute(
        """
        INSERT INTO jobs (
            id, org_id, queue, status, priority, payload, payload_meta,
            idempotency_key, finished_at
        )
        SELECT
            gen_random_uuid(),
            $1,
            'emails',
            'succeeded',
            5,
            '{"done": true}'::jsonb,
            '{}'::jsonb,
            'exp-idem-' || g::text,
            now() - interval '14 days'
        FROM generate_series(1, 11000) AS g
        """,
        org_id,
    )

    # 2,000 dead jobs + active dead_letters
    await conn.execute(
        """
        WITH dead_jobs AS (
            INSERT INTO jobs (
                id, org_id, queue, status, priority, payload, payload_meta,
                attempts, max_attempts, last_error, finished_at
            )
            SELECT
                gen_random_uuid(),
                $1,
                'emails',
                'dead',
                5,
                '{"dead": true}'::jsonb,
                '{}'::jsonb,
                3,
                3,
                'boom',
                now() - ((g % 600) * interval '1 second')
            FROM generate_series(1, 2000) AS g
            RETURNING id, org_id, queue, finished_at
        )
        INSERT INTO dead_letters (job_id, org_id, queue, reason, dead_at)
        SELECT id, org_id, queue, 'boom', finished_at
        FROM dead_jobs
        """,
        org_id,
    )

    # 1,000-step layered DAG (10 layers x 100 steps)
    wf_id = new_uuid7()
    await conn.execute(
        """
        INSERT INTO workflows (id, org_id, name, status, definition, total_steps, needs_advance)
        VALUES (
            $1, $2, 'explain-1000-dag', 'running', '{"name":"explain-1000-dag"}'::jsonb, 1000, FALSE
        )
        """,
        wf_id,
        org_id,
    )

    job_ids: list[UUID] = []
    step_keys: list[str] = []
    step_statuses: list[str] = []
    job_statuses: list[str] = []
    depends_list: list[list[str]] = []

    for layer in range(10):
        for idx in range(100):
            job_ids.append(new_uuid7())
            step_keys.append(f"l{layer}_{idx}")
            if layer == 0:
                step_statuses.append("succeeded")
                job_statuses.append("succeeded")
            else:
                step_statuses.append("blocked")
                job_statuses.append("blocked")
            deps = [] if layer == 0 else [f"l{layer - 1}_{idx}", f"l{layer - 1}_{(idx + 1) % 100}"]
            depends_list.append(deps)

    await conn.executemany(
        """
        INSERT INTO jobs (
            id, org_id, queue, status, priority, payload, payload_meta, workflow_id, step_key
        )
        VALUES ($1, $2, 'mesh-1000', $3, 5, '{"step":true}'::jsonb, '{}'::jsonb, $4, $5)
        """,
        [
            (jid, org_id, jst, wf_id, sk)
            for jid, jst, sk in zip(job_ids, job_statuses, step_keys, strict=True)
        ],
    )
    await conn.executemany(
        """
        INSERT INTO workflow_steps (
            workflow_id, org_id, step_key, job_id, queue, depends_on, continue_on_failure, status
        )
        VALUES ($1, $2, $3, $4, 'mesh-1000', $5::text[], FALSE, $6)
        """,
        [
            (wf_id, org_id, sk, jid, deps, sst)
            for sk, jid, deps, sst in zip(
                step_keys, job_ids, depends_list, step_statuses, strict=True
            )
        ],
    )

    await conn.execute("ANALYZE jobs;")
    await conn.execute("ANALYZE dead_letters;")
    await conn.execute("ANALYZE workflow_steps;")
    await conn.execute("ANALYZE workflows;")
    return wf_id, new_uuid7(), "l0_0"


async def _run_explain(
    conn: asyncpg.Connection,
    *,
    name: str,
    sql_file: str,
    args: tuple[Any, ...],
    mutating: bool,
) -> ExplainResult:
    sql = _load_sql(sql_file)
    explain_sql = f"EXPLAIN (ANALYZE, BUFFERS) {sql}"
    lines: list[str] = []

    if mutating:
        try:
            async with conn.transaction():
                rows = await conn.fetch(explain_sql, *args)
                lines = [str(r[0]) for r in rows]
                raise _ExplainRollback()
        except _ExplainRollback:
            pass
    else:
        rows = await conn.fetch(explain_sql, *args)
        lines = [str(r[0]) for r in rows]

    planning_ms: float | None = None
    execution_ms: float | None = None
    top_buffers = ""
    scans: list[str] = []

    for line in lines:
        if planning_ms is None:
            pm = _PLAN_TIME_RE.search(line)
            if pm:
                planning_ms = float(pm.group(1))
        if execution_ms is None:
            em = _EXEC_TIME_RE.search(line)
            if em:
                execution_ms = float(em.group(1))
        bm = _BUFFERS_RE.search(line)
        if bm and not top_buffers:
            top_buffers = bm.group(1).strip()
        for sm in _SCAN_TYPE_RE.finditer(line):
            scan = sm.group(1)
            if scan not in scans:
                scans.append(scan)

    return ExplainResult(
        name=name,
        sql_file=sql_file,
        mutating=mutating,
        plan_lines=lines,
        planning_ms=planning_ms,
        execution_ms=execution_ms,
        top_buffers=top_buffers or "none",
        scan_types=scans,
    )


def _format_markdown(results: list[ExplainResult]) -> str:
    by_name = {res.sql_file: res for res in results}
    old_dag = by_name["get_workflow_step_states.sql"]
    inc_files = (
        "get_step_children_with_jobs.sql",
        "get_workflow_steps_by_keys.sql",
        "get_workflow_rollup_stats.sql",
    )
    inc_exec = sum((by_name[f].execution_ms or 0.0) for f in inc_files)

    lines: list[str] = [
        "# PostgreSQL Hot-Path `EXPLAIN (ANALYZE, BUFFERS)` Plans",
        "",
        "Generated against PostgreSQL 16 via `scripts/explain_hot_paths.py` on a seeded",
        "`25,000`-job dataset (`8,000` pending, `2,000` running, `2,000` scheduled,",
        "`11,000` succeeded with idempotency keys, `2,000` dead + active `dead_letters`)",
        "plus a `1,000`-step layered DAG (`10` layers x `100` steps).",
        "Mutating queries ran inside rolled-back transactions.",
        "",
        "## Summary",
        "",
        "| Query | Mode | Scans Used | Planning (ms) | Execution (ms) | Root Buffers |",
        "| --- | --- | --- | ---: | ---: | --- |",
    ]
    for res in results:
        mode = "mutating (rolled back)" if res.mutating else "read-only"
        scans = ", ".join(res.scan_types) if res.scan_types else "-"
        p_ms = f"{res.planning_ms:.3f}" if res.planning_ms is not None else "-"
        e_ms = f"{res.execution_ms:.3f}" if res.execution_ms is not None else "-"
        lines.append(
            f"| `{res.sql_file}` | {mode} | {scans} | {p_ms} | {e_ms} | `{res.top_buffers}` |"
        )

    lines.extend(
        [
            "",
            "## Inline DAG Advancement Comparison (1,000-Step Mesh, 1 Completion)",
            "",
            (
                f"- Old full-DAG fetch (`get_workflow_step_states.sql`): "
                f"**{(old_dag.execution_ms or 0.0):.3f} ms** (`{old_dag.top_buffers}`)"
            ),
            (
                "- New incremental path (`get_step_children_with_jobs.sql` + "
                "`get_workflow_steps_by_keys.sql` + `get_workflow_rollup_stats.sql`): "
                f"**{inc_exec:.3f} ms** combined"
            ),
            "",
            "## Index & Planner Notes",
            "",
            (
                "- `claim_jobs.sql` uses `jobs_claim_idx` partial index "
                "`(org_id, queue, priority DESC, run_at, id) WHERE status = 'pending'`."
            ),
            (
                "- `reap_expired_leases.sql` uses `jobs_lease_idx` partial index "
                "`(lease_expires_at) WHERE status = 'running'`."
            ),
            (
                "- `promote_due_jobs.sql` uses `jobs_scheduled_idx` partial index "
                "`(run_at, id) WHERE status = 'scheduled'`."
            ),
            "- `list_jobs.sql` uses `jobs_org_created_idx` `(org_id, created_at DESC, id DESC)`.",
            (
                "- `list_dead_letters.sql` uses `dead_letters_active_idx` + "
                "`dead_letters` PK/index on `jobs`."
            ),
            (
                "- `get_step_children_with_jobs.sql` uses GIN index `steps_deps_gin_idx` "
                "(`depends_on @> ARRAY[$3::text]`); `get_workflow_steps_by_keys.sql` uses "
                "`workflow_steps` PK `(workflow_id, step_key)`."
            ),
            (
                "- For small/dense subsets (e.g., `11,000 / 26,000` old terminal rows or "
                "`1,000` workflow steps inside one org), PostgreSQL's cost optimizer may "
                "choose `Bitmap Heap Scan` or `Seq Scan` intentionally when table pages are few."
            ),
            "",
            "## Verbatim Plans",
            "",
        ]
    )

    for res in results:
        lines.extend(
            [
                f"### `{res.sql_file}` ({res.name})",
                "",
                "```text",
                *res.plan_lines,
                "```",
                "",
            ]
        )
    return "\n".join(lines)


async def run_all_explains(dsn: str, out_path: Path) -> None:
    """Seed synthetic skewed tables, capture EXPLAIN (ANALYZE, BUFFERS), and clean up."""
    conn = await asyncpg.connect(dsn)
    await conn.set_type_codec(
        "jsonb",
        encoder=_jsonb_encoder,
        decoder=_jsonb_decoder,
        schema="pg_catalog",
    )
    await conn.set_type_codec(
        "json",
        encoder=_jsonb_encoder,
        decoder=_jsonb_decoder,
        schema="pg_catalog",
    )

    org_id = new_uuid7()
    try:
        wf_id, worker_id, seed_key = await _seed_synthetic_data(conn, org_id)
        attempt_ids = [new_uuid7() for _ in range(10)]
        deps_parents = [seed_key, "l0_1"]

        specs: list[tuple[str, str, tuple[Any, ...], bool]] = [
            (
                "Claim pending jobs",
                "claim_jobs.sql",
                (org_id, ["emails", "billing"], 10, worker_id, attempt_ids, 30),
                True,
            ),
            (
                "Claim pending jobs with priority aging",
                "claim_jobs_aged.sql",
                (org_id, ["emails", "billing"], 10, worker_id, attempt_ids, 30, 5.0),
                True,
            ),
            ("Reap expired leases", "reap_expired_leases.sql", (1000,), True),
            ("Promote due scheduled jobs", "promote_due_jobs.sql", (1000,), True),
            (
                "List jobs keyset page 1",
                "list_jobs.sql",
                (org_id, None, None, None, None, None, None, 50),
                False,
            ),
            (
                "List active dead letters page 1",
                "list_dead_letters.sql",
                (org_id, None, None, None, 50),
                False,
            ),
            (
                "Cleanup expired idempotency keys",
                "cleanup_expired_idempotency_keys.sql",
                (7 * 86400, 1000),
                True,
            ),
            (
                "Old full-DAG fetch on 1,000 steps",
                "get_workflow_step_states.sql",
                (org_id, wf_id),
                False,
            ),
            (
                "New incremental DAG child fetch",
                "get_step_children_with_jobs.sql",
                (org_id, wf_id, seed_key),
                False,
            ),
            (
                "New incremental DAG missing parent fetch",
                "get_workflow_steps_by_keys.sql",
                (org_id, wf_id, deps_parents),
                False,
            ),
            (
                "New incremental DAG rollup stats",
                "get_workflow_rollup_stats.sql",
                (org_id, wf_id),
                False,
            ),
        ]

        results: list[ExplainResult] = []
        for name, sql_file, args, mutating in specs:
            res = await _run_explain(
                conn,
                name=name,
                sql_file=sql_file,
                args=args,
                mutating=mutating,
            )
            results.append(res)

        await asyncio.to_thread(_write_report, out_path, _format_markdown(results))
        print(f"Wrote {len(results)} EXPLAIN plans to {out_path}")
    finally:
        await conn.execute("DELETE FROM orgs WHERE id = $1", org_id)
        remaining = int(await conn.fetchval("SELECT count(*) FROM orgs WHERE id = $1", org_id) or 0)
        await conn.close()
        if remaining != 0:
            raise RuntimeError(f"Failed to clean up temporary org {org_id}")
        print(f"Cleaned up temporary org {org_id}.")


def _write_report(out_path: Path, content: str) -> None:
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(content, encoding="utf-8", newline="\n")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Run EXPLAIN (ANALYZE, BUFFERS) on Kiln hot paths."
    )
    parser.add_argument(
        "--dsn",
        default=None,
        help="PostgreSQL DSN (defaults to Settings().database_url)",
    )
    parser.add_argument(
        "--out",
        default=str(_REPO_ROOT / "docs" / "EXPLAIN_PLANS.md"),
        help="Markdown output path",
    )
    args = parser.parse_args(argv)
    dsn = str(args.dsn) if args.dsn else Settings().database_url
    asyncio.run(run_all_explains(dsn, Path(str(args.out))))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
