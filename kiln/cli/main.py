import asyncio
import sys
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Annotated, Any

import httpx
import orjson
import typer
from kiln_sdk import Client, KilnAPIError

app = typer.Typer(
    name="kilnctl",
    no_args_is_help=True,
    help="Kiln distributed job queue CLI.",
)
jobs_app = typer.Typer(no_args_is_help=True, help="Manage jobs.")
dlq_app = typer.Typer(no_args_is_help=True, help="Manage dead-letter queue entries.")
queues_app = typer.Typer(no_args_is_help=True, help="Manage queue policies and stats.")
workers_app = typer.Typer(no_args_is_help=True, help="Inspect registered workers.")
wf_app = typer.Typer(no_args_is_help=True, help="Manage DAG workflows.")
crons_app = typer.Typer(no_args_is_help=True, help="Manage recurring cron jobs (admin role).")

app.add_typer(jobs_app, name="jobs")
app.add_typer(dlq_app, name="dlq")
app.add_typer(queues_app, name="queues")
app.add_typer(workers_app, name="workers")
app.add_typer(wf_app, name="wf")
app.add_typer(crons_app, name="crons")


@dataclass(frozen=True, slots=True)
class CLIConfig:
    """Global configuration parsed from CLI flags and environment variables."""

    base_url: str
    api_key: str | None
    json_output: bool


def _get_cfg(ctx: typer.Context) -> CLIConfig:
    if not isinstance(ctx.obj, CLIConfig):
        raise typer.BadParameter("CLI configuration is not initialized.")
    return ctx.obj


def _build_client(cfg: CLIConfig) -> Client:
    if not cfg.api_key:
        typer.echo(
            "Error: API key is required (--api-key or KILN_API_KEY).",
            err=True,
        )
        raise typer.Exit(code=1)
    return Client(cfg.base_url, cfg.api_key)


def _run_action[T](
    cfg: CLIConfig,
    action: Callable[[Client], Awaitable[T]],
) -> T:
    async def _runner() -> T:
        async with _build_client(cfg) as client:
            return await action(client)

    try:
        return asyncio.run(_runner())
    except KilnAPIError as exc:
        typer.echo(f"API error {exc.status_code} ({exc.title}): {exc.detail}", err=True)
        raise typer.Exit(code=1) from exc
    except httpx.HTTPError as exc:
        typer.echo(f"HTTP error: {exc}", err=True)
        raise typer.Exit(code=1) from exc


def _echo_json(data: Any) -> None:
    typer.echo(orjson.dumps(data, option=orjson.OPT_INDENT_2).decode("utf-8"))


@app.callback()
def main_callback(
    ctx: typer.Context,
    base_url: Annotated[
        str,
        typer.Option("--base-url", envvar="KILN_BASE_URL", help="Kiln API base URL."),
    ] = "http://127.0.0.1:8000",
    api_key: Annotated[
        str | None,
        typer.Option("--api-key", envvar="KILN_API_KEY", help="Kiln Bearer API key."),
    ] = None,
    json_output: Annotated[
        bool,
        typer.Option("--json", help="Print raw JSON output."),
    ] = False,
) -> None:
    """Configure global connection and output settings for kilnctl."""
    ctx.obj = CLIConfig(base_url=base_url, api_key=api_key, json_output=json_output)


@jobs_app.command("enqueue")
def jobs_enqueue(
    ctx: typer.Context,
    queue: Annotated[str, typer.Argument(help="Target queue name.")],
    payload_json: Annotated[str, typer.Argument(help="JSON object payload.")],
    priority: Annotated[int, typer.Option(help="Priority 0..9.")] = 5,
    idempotency_key: Annotated[str | None, typer.Option(help="Idempotency key.")] = None,
    run_at: Annotated[str | None, typer.Option(help="ISO-8601 scheduled timestamp.")] = None,
    max_attempts: Annotated[int | None, typer.Option(help="Maximum attempts.")] = None,
    timeout_s: Annotated[int | None, typer.Option(help="Execution timeout in seconds.")] = None,
    retry_base_s: Annotated[float | None, typer.Option(help="Retry backoff base seconds.")] = None,
    retry_cap_s: Annotated[float | None, typer.Option(help="Retry backoff cap seconds.")] = None,
) -> None:
    """Enqueue a job onto a queue."""
    cfg = _get_cfg(ctx)
    try:
        parsed_payload = orjson.loads(payload_json)
    except orjson.JSONDecodeError as exc:
        typer.echo(f"Invalid payload JSON: {exc}", err=True)
        raise typer.Exit(code=1) from exc

    if not isinstance(parsed_payload, dict):
        typer.echo("Error: payload_json must decode to a JSON object.", err=True)
        raise typer.Exit(code=1)

    result = _run_action(
        cfg,
        lambda c: c.enqueue(
            queue,
            parsed_payload,
            priority=priority,
            idempotency_key=idempotency_key,
            run_at=run_at,
            max_attempts=max_attempts,
            timeout_s=timeout_s,
            retry_base_s=retry_base_s,
            retry_cap_s=retry_cap_s,
        ),
    )
    if cfg.json_output:
        _echo_json({"replayed": result.replayed, **result.job})
        return

    replay_suffix = " replayed=true" if result.replayed else ""
    typer.echo(
        f"id={result.job.get('id')} status={result.job.get('status')} "
        f"queue={result.job.get('queue')}{replay_suffix}"
    )


@jobs_app.command("get")
def jobs_get(
    ctx: typer.Context,
    job_id: Annotated[str, typer.Argument(help="Job UUID.")],
) -> None:
    """Inspect a single job and its attempt history."""
    cfg = _get_cfg(ctx)
    job = _run_action(cfg, lambda c: c.get_job(job_id))
    if cfg.json_output:
        _echo_json(job)
        return

    attempts = job.get("attempts")
    attempt_len = len(attempts) if isinstance(attempts, list) else 0
    typer.echo(
        f"id={job.get('id')} queue={job.get('queue')} status={job.get('status')} "
        f"attempt_count={job.get('attempt_count')} attempts={attempt_len}"
    )


@jobs_app.command("list")
def jobs_list(
    ctx: typer.Context,
    queue: Annotated[str | None, typer.Option(help="Filter by queue.")] = None,
    status: Annotated[str | None, typer.Option(help="Filter by status.")] = None,
    limit: Annotated[int, typer.Option(help="Maximum items to return.")] = 50,
    cursor: Annotated[str | None, typer.Option(help="Pagination cursor.")] = None,
) -> None:
    """List jobs."""
    cfg = _get_cfg(ctx)
    page = _run_action(
        cfg,
        lambda c: c.list_jobs(queue=queue, status=status, limit=limit, cursor=cursor),
    )
    if cfg.json_output:
        _echo_json(page)
        return

    items = page.get("items", [])
    for item in items:
        typer.echo(
            f"{item.get('id')} queue={item.get('queue')} status={item.get('status')} "
            f"attempt_count={item.get('attempt_count')}"
        )
    if page.get("next_cursor"):
        typer.echo(f"next_cursor={page['next_cursor']}")


@jobs_app.command("cancel")
def jobs_cancel(
    ctx: typer.Context,
    job_id: Annotated[str, typer.Argument(help="Job UUID.")],
) -> None:
    """Cancel a queued job or flag a running job for cancellation."""
    cfg = _get_cfg(ctx)
    job = _run_action(cfg, lambda c: c.cancel_job(job_id))
    if cfg.json_output:
        _echo_json(job)
        return
    typer.echo(
        f"id={job.get('id')} status={job.get('status')} "
        f"cancel_requested={job.get('cancel_requested')}"
    )


@jobs_app.command("retry")
def jobs_retry(
    ctx: typer.Context,
    job_id: Annotated[str, typer.Argument(help="Dead job UUID.")],
) -> None:
    """Retry a dead job."""
    cfg = _get_cfg(ctx)
    job = _run_action(cfg, lambda c: c.retry_job(job_id))
    if cfg.json_output:
        _echo_json(job)
        return
    typer.echo(f"id={job.get('id')} status={job.get('status')} queue={job.get('queue')}")


@dlq_app.command("list")
def dlq_list(
    ctx: typer.Context,
    queue: Annotated[str | None, typer.Option(help="Filter by queue.")] = None,
    limit: Annotated[int, typer.Option(help="Maximum items to return.")] = 50,
    cursor: Annotated[str | None, typer.Option(help="Pagination cursor.")] = None,
) -> None:
    """List active dead-letter entries."""
    cfg = _get_cfg(ctx)
    page = _run_action(cfg, lambda c: c.list_dlq(queue=queue, limit=limit, cursor=cursor))
    if cfg.json_output:
        _echo_json(page)
        return

    for item in page.get("items", []):
        typer.echo(
            f"{item.get('job_id')} queue={item.get('queue')} "
            f"attempts={item.get('attempts')} reason={item.get('reason')}"
        )
    if page.get("next_cursor"):
        typer.echo(f"next_cursor={page['next_cursor']}")


@dlq_app.command("inspect")
def dlq_inspect(
    ctx: typer.Context,
    job_id: Annotated[str, typer.Argument(help="Dead-letter job UUID.")],
) -> None:
    """Inspect a dead-letter entry with full job and attempt history."""
    cfg = _get_cfg(ctx)
    detail = _run_action(cfg, lambda c: c.get_dlq(job_id))
    if cfg.json_output:
        _echo_json(detail)
        return
    typer.echo(
        f"job_id={detail.get('job_id')} queue={detail.get('queue')} "
        f"reason={detail.get('reason')}"
    )


@dlq_app.command("retry")
def dlq_retry(
    ctx: typer.Context,
    job_id: Annotated[str, typer.Argument(help="Dead-letter job UUID.")],
) -> None:
    """Re-enqueue a dead-letter job."""
    cfg = _get_cfg(ctx)
    job = _run_action(cfg, lambda c: c.retry_job(job_id))
    if cfg.json_output:
        _echo_json(job)
        return
    typer.echo(f"id={job.get('id')} status={job.get('status')} queue={job.get('queue')}")


@dlq_app.command("discard")
def dlq_discard(
    ctx: typer.Context,
    job_id: Annotated[str, typer.Argument(help="Dead-letter job UUID.")],
) -> None:
    """Discard an active dead-letter entry."""
    cfg = _get_cfg(ctx)
    entry = _run_action(cfg, lambda c: c.discard_dlq(job_id))
    if cfg.json_output:
        _echo_json(entry)
        return
    typer.echo(
        f"job_id={entry.get('job_id')} queue={entry.get('queue')} "
        f"discarded_at={entry.get('discarded_at')}"
    )


@queues_app.command("ls")
def queues_ls(ctx: typer.Context) -> None:
    """List configured queues."""
    cfg = _get_cfg(ctx)
    queues = _run_action(cfg, lambda c: c.list_queues())
    if cfg.json_output:
        _echo_json(queues)
        return
    for q in queues:
        typer.echo(
            f"{q.get('name')} paused={q.get('paused')} "
            f"max_concurrency={q.get('max_concurrency')} "
            f"retry={q.get('retry_base_s')}s..{q.get('retry_cap_s')}s"
        )


@queues_app.command("create")
def queues_create(
    ctx: typer.Context,
    name: Annotated[str, typer.Argument(help="Queue name.")],
    max_concurrency: Annotated[int | None, typer.Option(help="Max running jobs.")] = None,
    rate_limit_per_sec: Annotated[float | None, typer.Option(help="Rate limit per second.")] = None,
    default_timeout_s: Annotated[int, typer.Option(help="Default timeout seconds.")] = 300,
    default_max_attempts: Annotated[int, typer.Option(help="Default max attempts.")] = 3,
    paused: Annotated[bool, typer.Option("--paused", help="Create queue paused.")] = False,
    retry_base_s: Annotated[float, typer.Option(help="Retry backoff base seconds.")] = 2.0,
    retry_cap_s: Annotated[float, typer.Option(help="Retry backoff cap seconds.")] = 600.0,
) -> None:
    """Create a queue configuration."""
    cfg = _get_cfg(ctx)
    queue = _run_action(
        cfg,
        lambda c: c.create_queue(
            name,
            max_concurrency=max_concurrency,
            rate_limit_per_sec=rate_limit_per_sec,
            default_timeout_s=default_timeout_s,
            default_max_attempts=default_max_attempts,
            paused=paused,
            retry_base_s=retry_base_s,
            retry_cap_s=retry_cap_s,
        ),
    )
    if cfg.json_output:
        _echo_json(queue)
        return
    typer.echo(
        f"name={queue.get('name')} paused={queue.get('paused')} "
        f"max_concurrency={queue.get('max_concurrency')}"
    )


@queues_app.command("pause")
def queues_pause(
    ctx: typer.Context,
    name: Annotated[str, typer.Argument(help="Queue name.")],
) -> None:
    """Pause job claiming on a queue."""
    cfg = _get_cfg(ctx)
    queue = _run_action(cfg, lambda c: c.update_queue(name, paused=True))
    if cfg.json_output:
        _echo_json(queue)
        return
    typer.echo(f"name={queue.get('name')} paused={queue.get('paused')}")


@queues_app.command("resume")
def queues_resume(
    ctx: typer.Context,
    name: Annotated[str, typer.Argument(help="Queue name.")],
) -> None:
    """Resume job claiming on a queue."""
    cfg = _get_cfg(ctx)
    queue = _run_action(cfg, lambda c: c.update_queue(name, paused=False))
    if cfg.json_output:
        _echo_json(queue)
        return
    typer.echo(f"name={queue.get('name')} paused={queue.get('paused')}")


@queues_app.command("stats")
def queues_stats(
    ctx: typer.Context,
    name: Annotated[str, typer.Argument(help="Queue name.")],
) -> None:
    """Show live depths and DLQ count for a queue."""
    cfg = _get_cfg(ctx)
    stats = _run_action(cfg, lambda c: c.queue_stats(name))
    if cfg.json_output:
        _echo_json(stats)
        return
    depths = stats.get("depths", {})
    typer.echo(
        f"queue={stats.get('queue')} pending={depths.get('pending', 0)} "
        f"running={depths.get('running', 0)} scheduled={depths.get('scheduled', 0)} "
        f"dead={depths.get('dead', 0)} dlq_depth={stats.get('dlq_depth', 0)}"
    )


@workers_app.command("ls")
def workers_ls(
    ctx: typer.Context,
    limit: Annotated[int, typer.Option(help="Maximum workers to return.")] = 100,
) -> None:
    """List registered workers."""
    cfg = _get_cfg(ctx)
    workers = _run_action(cfg, lambda c: c.list_workers(limit=limit))
    if cfg.json_output:
        _echo_json(workers)
        return
    for w in workers:
        typer.echo(
            f"{w.get('id')} hostname={w.get('hostname')} pid={w.get('pid')} "
            f"queues={w.get('queues')} last_heartbeat_at={w.get('last_heartbeat_at')}"
        )


_WF_TERMINAL_STATUSES = frozenset({"succeeded", "failed", "cancelled"})


def _workflow_signature(wf: dict[str, Any]) -> tuple[Any, ...]:
    steps = wf.get("steps")
    step_sigs = (
        tuple((s.get("step_key"), s.get("status")) for s in steps if isinstance(s, dict))
        if isinstance(steps, list)
        else ()
    )
    return (wf.get("status"), step_sigs)


def _print_workflow_snapshot(wf: dict[str, Any]) -> None:
    typer.echo(
        f"id={wf.get('id')} name={wf.get('name')} status={wf.get('status')} "
        f"total_steps={wf.get('total_steps')}"
    )
    steps = wf.get("steps")
    if isinstance(steps, list):
        for s in steps:
            if isinstance(s, dict):
                typer.echo(
                    f"  step={s.get('step_key')} status={s.get('status')} "
                    f"queue={s.get('queue')} job_id={s.get('job_id')}"
                )


def _print_workflow_delta(wf: dict[str, Any], prev_sig: tuple[Any, ...]) -> None:
    prev_steps = dict(prev_sig[1]) if len(prev_sig) > 1 else {}
    changes: list[str] = []
    steps = wf.get("steps")
    if isinstance(steps, list):
        for s in steps:
            if isinstance(s, dict):
                key = s.get("step_key")
                status_val = s.get("status")
                if prev_steps.get(key) != status_val:
                    changes.append(f"{key}={status_val}")
    detail = " ".join(changes) if changes else "updated"
    typer.echo(f"status={wf.get('status')} {detail}")


@wf_app.command("submit")
def wf_submit(
    ctx: typer.Context,
    file_path: Annotated[
        str, typer.Argument(help="Path to workflow JSON file, or '-' for stdin.")
    ],
) -> None:
    """Submit a workflow definition from a JSON file or stdin."""
    cfg = _get_cfg(ctx)
    try:
        raw_bytes = (
            sys.stdin.buffer.read() if file_path == "-" else Path(file_path).read_bytes()
        )
    except OSError as exc:
        typer.echo(f"Error reading workflow file '{file_path}': {exc}", err=True)
        raise typer.Exit(code=1) from exc

    try:
        parsed = orjson.loads(raw_bytes)
    except orjson.JSONDecodeError as exc:
        typer.echo(f"Invalid workflow JSON: {exc}", err=True)
        raise typer.Exit(code=1) from exc

    if not isinstance(parsed, dict):
        typer.echo("Error: workflow definition must decode to a JSON object.", err=True)
        raise typer.Exit(code=1)

    wf = _run_action(cfg, lambda c: c.submit_workflow(parsed))
    if cfg.json_output:
        _echo_json(wf)
        return
    typer.echo(
        f"id={wf.get('id')} name={wf.get('name')} status={wf.get('status')} "
        f"total_steps={wf.get('total_steps')}"
    )


@wf_app.command("get")
def wf_get(
    ctx: typer.Context,
    workflow_id: Annotated[str, typer.Argument(help="Workflow UUID.")],
    watch: Annotated[bool, typer.Option("--watch", help="Poll until workflow completes.")] = False,
    interval: Annotated[float, typer.Option(help="Poll interval seconds for --watch.")] = 1.0,
    max_polls: Annotated[
        int, typer.Option(help="Maximum polls when watching (0 = until terminal).")
    ] = 0,
) -> None:
    """Inspect a workflow and optionally watch its progress until terminal state."""
    if interval <= 0:
        typer.echo("Error: --interval must be greater than 0.", err=True)
        raise typer.Exit(code=1)
    if max_polls < 0:
        typer.echo("Error: --max-polls must be >= 0.", err=True)
        raise typer.Exit(code=1)

    cfg = _get_cfg(ctx)
    if not watch:
        wf = _run_action(cfg, lambda c: c.get_workflow(workflow_id))
        if cfg.json_output:
            _echo_json(wf)
            return
        _print_workflow_snapshot(wf)
        return

    async def _watch(client: Client) -> None:
        last_sig: tuple[Any, ...] | None = None
        polls = 0
        while True:
            wf = await client.get_workflow(workflow_id)
            polls += 1
            sig = _workflow_signature(wf)
            is_terminal = wf.get("status") in _WF_TERMINAL_STATUSES

            if cfg.json_output:
                if sig != last_sig or is_terminal:
                    typer.echo(orjson.dumps(wf).decode("utf-8"))
            else:
                if last_sig is None or is_terminal:
                    _print_workflow_snapshot(wf)
                elif sig != last_sig:
                    _print_workflow_delta(wf, last_sig)

            last_sig = sig
            if is_terminal or (max_polls > 0 and polls >= max_polls):
                break
            await asyncio.sleep(interval)

    try:
        _run_action(cfg, _watch)
    except KeyboardInterrupt as exc:
        typer.echo("Stopped watching workflow.", err=True)
        raise typer.Exit(code=0) from exc


@wf_app.command("ls")
def wf_ls(
    ctx: typer.Context,
    status: Annotated[str | None, typer.Option(help="Filter by workflow status.")] = None,
    limit: Annotated[int, typer.Option(help="Maximum items to return.")] = 50,
    cursor: Annotated[str | None, typer.Option(help="Pagination cursor.")] = None,
) -> None:
    """List workflows."""
    cfg = _get_cfg(ctx)
    page = _run_action(
        cfg,
        lambda c: c.list_workflows(status=status, limit=limit, cursor=cursor),
    )
    if cfg.json_output:
        _echo_json(page)
        return

    for item in page.get("items", []):
        typer.echo(
            f"{item.get('id')} name={item.get('name')} status={item.get('status')} "
            f"total_steps={item.get('total_steps')} created_at={item.get('created_at')}"
        )
    if page.get("next_cursor"):
        typer.echo(f"next_cursor={page['next_cursor']}")


@wf_app.command("cancel")
def wf_cancel(
    ctx: typer.Context,
    workflow_id: Annotated[str, typer.Argument(help="Workflow UUID.")],
) -> None:
    """Cancel an active workflow."""
    cfg = _get_cfg(ctx)
    wf = _run_action(cfg, lambda c: c.cancel_workflow(workflow_id))
    if cfg.json_output:
        _echo_json(wf)
        return
    typer.echo(f"id={wf.get('id')} status={wf.get('status')}")


@crons_app.command("ls")
def crons_ls(
    ctx: typer.Context,
    enabled: Annotated[
        bool | None,
        typer.Option("--enabled/--disabled", help="Filter by enabled status."),
    ] = None,
    limit: Annotated[int, typer.Option(help="Maximum items to return.")] = 50,
    cursor: Annotated[str | None, typer.Option(help="Pagination cursor.")] = None,
) -> None:
    """List scheduled cron jobs."""
    cfg = _get_cfg(ctx)
    page = _run_action(
        cfg,
        lambda c: c.list_crons(enabled=enabled, limit=limit, cursor=cursor),
    )
    if cfg.json_output:
        _echo_json(page)
        return

    for item in page.get("items", []):
        typer.echo(
            f"{item.get('id')} name={item.get('name')} queue={item.get('queue')} "
            f"cron_expr={item.get('cron_expr')!r} timezone={item.get('timezone')} "
            f"enabled={item.get('enabled')} next_run_at={item.get('next_run_at')}"
        )
    if page.get("next_cursor"):
        typer.echo(f"next_cursor={page['next_cursor']}")


@crons_app.command("get")
def crons_get(
    ctx: typer.Context,
    cron_id: Annotated[str, typer.Argument(help="Cron UUID.")],
) -> None:
    """Inspect a single cron schedule."""
    cfg = _get_cfg(ctx)
    cron = _run_action(cfg, lambda c: c.get_cron(cron_id))
    if cfg.json_output:
        _echo_json(cron)
        return
    typer.echo(
        f"id={cron.get('id')} name={cron.get('name')} queue={cron.get('queue')} "
        f"cron_expr={cron.get('cron_expr')!r} timezone={cron.get('timezone')} "
        f"enabled={cron.get('enabled')} misfire_policy={cron.get('misfire_policy')} "
        f"next_run_at={cron.get('next_run_at')} last_run_at={cron.get('last_run_at')}"
    )


@crons_app.command("create")
def crons_create(
    ctx: typer.Context,
    name: Annotated[str, typer.Argument(help="Unique cron schedule name.")],
    queue: Annotated[str, typer.Argument(help="Target queue name.")],
    cron_expr: Annotated[str, typer.Argument(help="5-field cron or '@every <N><s|m|h|d>'.")],
    payload_json: Annotated[str, typer.Argument(help="JSON object payload.")] = "{}",
    timezone: Annotated[str, typer.Option(help="IANA timezone name.")] = "UTC",
    priority: Annotated[int, typer.Option(help="Priority 0..9.")] = 5,
    max_attempts: Annotated[int, typer.Option(help="Maximum attempts 1..50.")] = 3,
    timeout_s: Annotated[int, typer.Option(help="Timeout in seconds.")] = 300,
    retry_base_s: Annotated[float | None, typer.Option(help="Retry backoff base seconds.")] = None,
    retry_cap_s: Annotated[float | None, typer.Option(help="Retry backoff cap seconds.")] = None,
    misfire_policy: Annotated[str, typer.Option(help="Misfire policy: fire_once or skip.")] = (
        "fire_once"
    ),
    disabled: Annotated[bool, typer.Option("--disabled", help="Create cron disabled.")] = False,
) -> None:
    """Create a scheduled cron job."""
    cfg = _get_cfg(ctx)
    try:
        parsed_payload = orjson.loads(payload_json)
    except orjson.JSONDecodeError as exc:
        typer.echo(f"Invalid payload JSON: {exc}", err=True)
        raise typer.Exit(code=1) from exc

    if not isinstance(parsed_payload, dict):
        typer.echo("Error: payload_json must decode to a JSON object.", err=True)
        raise typer.Exit(code=1)

    cron = _run_action(
        cfg,
        lambda c: c.create_cron(
            name,
            queue,
            cron_expr,
            timezone=timezone,
            payload=parsed_payload,
            priority=priority,
            max_attempts=max_attempts,
            timeout_s=timeout_s,
            retry_base_s=retry_base_s,
            retry_cap_s=retry_cap_s,
            enabled=not disabled,
            misfire_policy=misfire_policy,
        ),
    )
    if cfg.json_output:
        _echo_json(cron)
        return
    typer.echo(
        f"id={cron.get('id')} name={cron.get('name')} queue={cron.get('queue')} "
        f"enabled={cron.get('enabled')} next_run_at={cron.get('next_run_at')}"
    )


@crons_app.command("pause")
def crons_pause(
    ctx: typer.Context,
    cron_id: Annotated[str, typer.Argument(help="Cron UUID.")],
) -> None:
    """Disable a scheduled cron job."""
    cfg = _get_cfg(ctx)
    cron = _run_action(cfg, lambda c: c.update_cron(cron_id, enabled=False))
    if cfg.json_output:
        _echo_json(cron)
        return
    typer.echo(f"id={cron.get('id')} name={cron.get('name')} enabled={cron.get('enabled')}")


@crons_app.command("resume")
def crons_resume(
    ctx: typer.Context,
    cron_id: Annotated[str, typer.Argument(help="Cron UUID.")],
) -> None:
    """Enable a scheduled cron job."""
    cfg = _get_cfg(ctx)
    cron = _run_action(cfg, lambda c: c.update_cron(cron_id, enabled=True))
    if cfg.json_output:
        _echo_json(cron)
        return
    typer.echo(
        f"id={cron.get('id')} name={cron.get('name')} enabled={cron.get('enabled')} "
        f"next_run_at={cron.get('next_run_at')}"
    )


@crons_app.command("delete")
def crons_delete(
    ctx: typer.Context,
    cron_id: Annotated[str, typer.Argument(help="Cron UUID.")],
) -> None:
    """Delete a scheduled cron job."""
    cfg = _get_cfg(ctx)
    _run_action(cfg, lambda c: c.delete_cron(cron_id))
    if cfg.json_output:
        _echo_json({"deleted": True, "id": cron_id})
        return
    typer.echo(f"deleted id={cron_id}")


if __name__ == "__main__":
    app()
