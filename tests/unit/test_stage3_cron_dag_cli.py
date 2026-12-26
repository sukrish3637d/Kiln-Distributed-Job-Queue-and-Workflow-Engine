import time
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from uuid import uuid4

import httpx
import orjson
import pytest
from kiln_sdk import Client
from typer.testing import CliRunner

import kiln.cli.main as cli_main
from kiln.scheduler.cron_expr import (
    cron_idempotency_key,
    next_run_after,
    parse_timezone,
    resolve_due_cron_fire,
    validate_cron_expr,
)
from kiln.workflow.conditions import ConditionError, evaluate_condition, validate_condition
from kiln.workflow.validate import (
    MAX_WORKFLOW_STEPS,
    WorkflowValidationError,
    validate_workflow_definition,
)


@pytest.mark.parametrize(
    "expr",
    [
        "* * * * *",
        "0 9 * * 1-5",
        "*/15 0,12 1-15 * *",
        "@every 30s",
        "@every 5m",
        "@every 2h",
        "@every 1d",
    ],
)
def test_validate_cron_expr_accepts_valid(expr: str) -> None:
    validate_cron_expr(expr)


@pytest.mark.parametrize(
    "expr",
    [
        "",
        "   ",
        "invalid cron",
        "* * * * * *",
        "0 0 * * * 2026",
        "@every 0s",
        "@every -5m",
        "@every 10w",
        "@every abc",
    ],
)
def test_validate_cron_expr_rejects_invalid(expr: str) -> None:
    with pytest.raises(ValueError):
        validate_cron_expr(expr)


def test_parse_timezone() -> None:
    assert str(parse_timezone("UTC")) == "UTC"
    assert str(parse_timezone("Asia/Kolkata")) == "Asia/Kolkata"
    assert str(parse_timezone("America/New_York")) == "America/New_York"

    for bad in ("", "  ", " UTC", "Mars/Olympus_Mons", "Not/A_Zone"):
        with pytest.raises(ValueError):
            parse_timezone(bad)


def test_next_run_after_naive_rejected_and_ist_dst_accuracy() -> None:
    with pytest.raises(ValueError):
        next_run_after("* * * * *", "UTC", datetime(2026, 12, 26, 10, 0))

    # Asia/Kolkata (+05:30): 09:30 IST == 04:00 UTC.
    ist_nxt = next_run_after("30 9 * * *", "Asia/Kolkata", datetime(2026, 12, 26, 0, 0, tzinfo=UTC))
    assert ist_nxt.tzinfo == UTC
    assert ist_nxt == datetime(2026, 12, 26, 4, 0, tzinfo=UTC)

    # America/New_York spring-forward 2026-03-08: 02:00 EST -> 03:00 EDT (02:30 does not exist).
    spring_after = datetime(2026, 3, 8, 6, 45, tzinfo=UTC)
    spring_nxt = next_run_after("30 2 * * *", "America/New_York", spring_after)
    assert spring_nxt.tzinfo == UTC
    assert spring_nxt > spring_after

    # America/New_York fall-back 2026-11-01: 01:00-02:00 repeats; ensure monotonic UTC progression.
    pre_fallback = datetime(2026, 11, 1, 5, 15, tzinfo=UTC)  # 01:15 EDT
    fallback_one = next_run_after("30 1 * * *", "America/New_York", pre_fallback)
    assert fallback_one.tzinfo == UTC
    assert fallback_one > pre_fallback

    mid_fallback = datetime(2026, 11, 1, 5, 45, tzinfo=UTC)  # 01:45 EDT
    fallback_every30 = next_run_after("*/30 * * * *", "America/New_York", mid_fallback)
    assert fallback_every30.tzinfo == UTC
    assert fallback_every30 == datetime(2026, 11, 1, 6, 0, tzinfo=UTC)


def test_resolve_due_cron_fire_policies_and_idempotency_key() -> None:
    scheduled = datetime(2026, 12, 26, 10, 0, tzinfo=UTC)
    outage_now = scheduled + timedelta(hours=5, seconds=17)

    # fire_once after 5h outage on @every 30s (O(1)) and on */5 * * * *
    fire_every, nxt_every = resolve_due_cron_fire(
        "@every 30s", "UTC", scheduled, outage_now, "fire_once"
    )
    assert fire_every == scheduled
    assert nxt_every > outage_now
    assert (nxt_every - scheduled).total_seconds() % 30 == 0

    fire_cron, nxt_cron = resolve_due_cron_fire(
        "*/5 * * * *", "UTC", scheduled, outage_now, "fire_once"
    )
    assert fire_cron == scheduled
    assert nxt_cron == datetime(2026, 12, 26, 15, 5, tzinfo=UTC)

    # skip policy: within 60s grace fires; >60s late skips cleanly
    grace_fire, grace_nxt = resolve_due_cron_fire(
        "@every 1m", "UTC", scheduled, scheduled + timedelta(seconds=20), "skip"
    )
    assert grace_fire == scheduled
    assert grace_nxt == scheduled + timedelta(minutes=1)

    stale_fire, stale_nxt = resolve_due_cron_fire(
        "*/5 * * * *", "UTC", scheduled, scheduled + timedelta(seconds=90), "skip"
    )
    assert stale_fire is None
    assert stale_nxt == scheduled + timedelta(minutes=5)

    # Idempotency key normalizes offset timestamps to identical UTC strings
    cron_id = uuid4()
    ist = timezone(timedelta(hours=5, minutes=30))
    ts_utc = datetime(2026, 12, 26, 4, 0, tzinfo=UTC)
    ts_ist = ts_utc.astimezone(ist)
    assert cron_idempotency_key(cron_id, ts_utc) == cron_idempotency_key(cron_id, ts_ist)


@pytest.mark.parametrize(
    "bad_cond",
    [
        {"eval": ["1 == 1"]},
        {"eq": ["$.a"]},
        {"eq": ["$.a", 1, 2]},
        {"exists": ["$.a", "$.b"]},
        {"not": ["$.a"]},
        {"and": []},
        {"eq": ["$._secret.token", "x"]},
        {"eq": ["$.a._hidden", 1]},
        {"eq": ["$.", 1]},
        {"and": [{"and": [{"eq": ["$.a", 1]}]}]},  # depth check tested deeply below
    ],
)
def test_validate_condition_rejects_malformed(bad_cond: dict[str, Any]) -> None:
    if bad_cond == {"and": [{"and": [{"eq": ["$.a", 1]}]}]}:
        # Depth 3 is valid; wrapping 17 levels deep exceeds MAX_CONDITION_DEPTH=16.
        validate_condition(bad_cond)
        deep: dict[str, Any] = {"eq": ["$.a", 1]}
        for _ in range(17):
            deep = {"and": [deep]}
        with pytest.raises(ConditionError):
            validate_condition(deep)
        return
    with pytest.raises(ConditionError):
        validate_condition(bad_cond)


def test_evaluate_condition_operators_and_edge_cases() -> None:
    assert evaluate_condition(None, {}) is True

    ctx: dict[str, Any] = {
        "load": {"status": "succeeded", "result": {"rows": 42, "tags": ["a", "b"], "flag": True}},
        "items": [{"count": 5}, {"count": 15}],
        "text": "10",
    }
    assert evaluate_condition({"eq": ["$.load.result.rows", 42]}, ctx) is True
    assert evaluate_condition({"ne": ["$.load.result.rows", 0]}, ctx) is True
    assert evaluate_condition({"gt": ["$.load.result.rows", 40]}, ctx) is True
    assert evaluate_condition({"gte": ["$.load.result.rows", 42]}, ctx) is True
    assert evaluate_condition({"lt": ["$.items.0.count", 10]}, ctx) is True
    assert evaluate_condition({"lte": ["$.items.1.count", 15]}, ctx) is True
    assert evaluate_condition({"in": ["b", "$.load.result.tags"]}, ctx) is True
    assert evaluate_condition({"exists": ["$.load.result.rows"]}, ctx) is True
    assert evaluate_condition({"exists": ["$.missing.field"]}, ctx) is False
    assert evaluate_condition({"not": [{"exists": ["$.missing.field"]}]}, ctx) is True
    assert (
        evaluate_condition(
            {
                "and": [
                    {"eq": ["$.load.status", "succeeded"]},
                    {"or": [{"gt": ["$.load.result.rows", 100]}, {"eq": ["$.items.0.count", 5]}]},
                ]
            },
            ctx,
        )
        is True
    )

    # Missing paths and incompatible types evaluate safely to False without raising
    assert evaluate_condition({"gt": ["$.missing.val", 0]}, ctx) is False
    assert evaluate_condition({"eq": ["$.missing.val", None]}, ctx) is False
    assert evaluate_condition({"gt": ["$.text", 5]}, ctx) is False
    assert evaluate_condition({"eq": ["$.load.result.flag", 1]}, ctx) is False
    assert evaluate_condition({"gt": ["$.load.result.flag", 0]}, ctx) is False


def test_validate_workflow_definition_diamond_limits_cycles_and_1000_steps() -> None:
    diamond = validate_workflow_definition(
        {
            "name": "etl-diamond",
            "steps": [
                {"key": "extract", "queue": "etl"},
                {"key": "transform_a", "queue": "etl", "depends_on": ["extract"]},
                {"key": "transform_b", "queue": "etl", "depends_on": ["extract"]},
                {
                    "key": "load",
                    "queue": "etl",
                    "depends_on": ["transform_a", "transform_b"],
                    "condition": {"gt": ["$.extract.result.rows", 0]},  # transitive ancestor
                },
            ],
        }
    )
    assert diamond.root_steps == ["extract"]
    assert set(diamond.children["extract"]) == {"transform_a", "transform_b"}
    assert diamond.max_depth == 3
    assert diamond.topo_order[0] == "extract"
    assert diamond.topo_order[-1] == "load"

    invalid_cases: list[dict[str, Any]] = [
        {"name": "empty", "steps": []},
        {
            "name": "dup-keys",
            "steps": [{"key": "a", "queue": "q"}, {"key": "a", "queue": "q"}],
        },
        {
            "name": "dup-deps",
            "steps": [
                {"key": "a", "queue": "q"},
                {"key": "b", "queue": "q", "depends_on": ["a", "a"]},
            ],
        },
        {"name": "self-dep", "steps": [{"key": "a", "queue": "q", "depends_on": ["a"]}]},
        {"name": "missing-dep", "steps": [{"key": "a", "queue": "q", "depends_on": ["ghost"]}]},
        {
            "name": "cycle-2",
            "steps": [
                {"key": "a", "queue": "q", "depends_on": ["b"]},
                {"key": "b", "queue": "q", "depends_on": ["a"]},
            ],
        },
        {
            "name": "cycle-3",
            "steps": [
                {"key": "a", "queue": "q", "depends_on": ["c"]},
                {"key": "b", "queue": "q", "depends_on": ["a"]},
                {"key": "c", "queue": "q", "depends_on": ["b"]},
            ],
        },
        {
            "name": "bad-retry",
            "steps": [{"key": "a", "queue": "q", "retry_base_s": 10.0, "retry_cap_s": 2.0}],
        },
        {
            "name": "sibling-cond",
            "steps": [
                {"key": "a", "queue": "q"},
                {"key": "b", "queue": "q", "condition": {"eq": ["$.a.status", "succeeded"]}},
            ],
        },
        {
            "name": "unknown-cond",
            "steps": [
                {"key": "a", "queue": "q", "condition": {"exists": ["$.nobody.result"]}},
            ],
        },
        {
            "name": "oversized-payload",
            "steps": [{"key": "a", "queue": "q", "payload": {"blob": "x" * 270_000}}],
        },
    ]
    for bad in invalid_cases:
        with pytest.raises(WorkflowValidationError):
            validate_workflow_definition(bad)

    # Too deep (101 > 100)
    deep_steps = [{"key": "s0", "queue": "q"}] + [
        {"key": f"s{i}", "queue": "q", "depends_on": [f"s{i - 1}"]} for i in range(1, 101)
    ]
    with pytest.raises(WorkflowValidationError):
        validate_workflow_definition({"name": "too-deep", "steps": deep_steps})

    # Too many steps (5001 > 5000)
    too_many = [{"key": f"n{i}", "queue": "q"} for i in range(MAX_WORKFLOW_STEPS + 1)]
    with pytest.raises(WorkflowValidationError):
        validate_workflow_definition({"name": "too-many", "steps": too_many})

    # 1,000-step layered DAG validates sub-second
    steps_1000: list[dict[str, Any]] = []
    for layer in range(10):
        for idx in range(100):
            deps = [] if layer == 0 else [f"l{layer - 1}_{idx}", f"l{layer - 1}_{(idx + 1) % 100}"]
            steps_1000.append({"key": f"l{layer}_{idx}", "queue": "batch", "depends_on": deps})
    t0 = time.monotonic()
    validated_1000 = validate_workflow_definition({"name": "mesh-1000", "steps": steps_1000})
    assert time.monotonic() - t0 < 1.0
    assert len(validated_1000.topo_order) == 1000
    assert validated_1000.max_depth == 10


def test_kilnctl_wf_and_crons_commands(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    runner = CliRunner()
    wf_id = str(uuid4())
    cron_id = str(uuid4())
    watch_calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal watch_calls
        if request.method == "POST" and request.url.path == "/v1/workflows":
            body = orjson.loads(request.content)
            return httpx.Response(
                201,
                json={
                    "id": wf_id,
                    "name": body["name"],
                    "status": "running",
                    "total_steps": len(body["steps"]),
                    "steps": [],
                },
            )
        if request.method == "GET" and request.url.path == f"/v1/workflows/{wf_id}":
            watch_calls += 1
            if watch_calls in (1, 4):
                status_val = "running"
                step_b = "blocked"
            elif watch_calls in (2, 5):
                status_val = "running"
                step_b = "pending"
            else:
                status_val = "succeeded"
                step_b = "succeeded"
            return httpx.Response(
                200,
                json={
                    "id": wf_id,
                    "name": "demo",
                    "status": status_val,
                    "total_steps": 2,
                    "steps": [
                        {"step_key": "a", "status": "succeeded", "queue": "q", "job_id": "j1"},
                        {"step_key": "b", "status": step_b, "queue": "q", "job_id": "j2"},
                    ],
                },
            )
        if request.method == "GET" and request.url.path == "/v1/workflows":
            assert request.url.params["status"] == "running"
            return httpx.Response(
                200,
                json={
                    "items": [
                        {
                            "id": wf_id,
                            "name": "demo",
                            "status": "running",
                            "total_steps": 2,
                            "created_at": "2026-12-26T00:00:00Z",
                        }
                    ],
                    "next_cursor": None,
                },
            )
        if request.method == "POST" and request.url.path == f"/v1/workflows/{wf_id}:cancel":
            return httpx.Response(200, json={"id": wf_id, "status": "cancelled"})
        if request.method == "GET" and request.url.path == "/v1/crons":
            return httpx.Response(
                200,
                json={
                    "items": [
                        {
                            "id": cron_id,
                            "name": "nightly",
                            "queue": "etl",
                            "cron_expr": "0 2 * * *",
                            "timezone": "UTC",
                            "enabled": request.url.params.get("enabled") != "false",
                            "next_run_at": "2026-12-27T02:00:00Z",
                        }
                    ],
                    "next_cursor": None,
                },
            )
        if request.method == "GET" and request.url.path == f"/v1/crons/{cron_id}":
            return httpx.Response(
                200,
                json={
                    "id": cron_id,
                    "name": "nightly",
                    "queue": "etl",
                    "cron_expr": "0 2 * * *",
                    "timezone": "UTC",
                    "enabled": True,
                    "misfire_policy": "fire_once",
                    "next_run_at": "2026-12-27T02:00:00Z",
                    "last_run_at": None,
                },
            )
        if request.method == "POST" and request.url.path == "/v1/crons":
            body = orjson.loads(request.content)
            assert body["enabled"] is False
            assert body["misfire_policy"] == "skip"
            return httpx.Response(
                201,
                json={
                    "id": cron_id,
                    "name": body["name"],
                    "queue": body["queue"],
                    "enabled": body["enabled"],
                    "next_run_at": "2026-12-27T02:00:00Z",
                },
            )
        if request.method == "PATCH" and request.url.path == f"/v1/crons/{cron_id}":
            body = orjson.loads(request.content)
            return httpx.Response(
                200,
                json={
                    "id": cron_id,
                    "name": "nightly",
                    "enabled": body["enabled"],
                    "next_run_at": "2026-12-27T02:00:00Z",
                },
            )
        if request.method == "DELETE" and request.url.path == f"/v1/crons/{cron_id}":
            return httpx.Response(204)
        if request.method == "GET" and request.url.path == "/v1/crons/missing-id":
            return httpx.Response(
                404,
                headers={"content-type": "application/problem+json"},
                json={"type": "about:blank", "title": "Not Found", "status": 404, "detail": "nope"},
            )
        return httpx.Response(404, json={"detail": "unhandled"})

    transport = httpx.MockTransport(handler)
    monkeypatch.setattr(
        cli_main,
        "_build_client",
        lambda cfg: Client(cfg.base_url, "kiln_test_key", transport=transport),
    )

    wf_file = tmp_path / "wf.json"
    wf_file.write_bytes(
        orjson.dumps({"name": "demo", "steps": [{"key": "a", "queue": "q"}]})
    )

    base = ["--api-key", "kiln_test_key"]

    r_sub = runner.invoke(cli_main.app, [*base, "wf", "submit", str(wf_file)])
    assert r_sub.exit_code == 0, r_sub.output
    assert wf_id in r_sub.output

    r_stdin = runner.invoke(
        cli_main.app,
        [*base, "wf", "submit", "-"],
        input=b'{"name":"stdin-wf","steps":[{"key":"a","queue":"q"}]}',
    )
    assert r_stdin.exit_code == 0, r_stdin.output

    r_bad_wf = runner.invoke(cli_main.app, [*base, "wf", "submit", "-"], input=b"[1,2]")
    assert r_bad_wf.exit_code == 1

    # Single wf get
    r_get = runner.invoke(cli_main.app, [*base, "wf", "get", wf_id])
    assert r_get.exit_code == 0 and "status=running" in r_get.output

    # Reset watch_calls: 1->2->3 (3 polls then exit immediately on succeeded)
    watch_calls = 0
    r_watch_text = runner.invoke(
        cli_main.app,
        [*base, "wf", "get", wf_id, "--watch", "--interval", "0.01", "--max-polls", "5"],
    )
    assert r_watch_text.exit_code == 0, r_watch_text.output
    assert watch_calls == 3
    assert "status=succeeded" in r_watch_text.output

    watch_calls = 3
    r_watch_json = runner.invoke(
        cli_main.app,
        [*base, "--json", "wf", "get", wf_id, "--watch", "--interval", "0.01", "--max-polls", "5"],
    )
    assert r_watch_json.exit_code == 0, r_watch_json.output
    assert watch_calls == 6
    ndjson_lines = [orjson.loads(line) for line in r_watch_json.output.strip().splitlines()]
    assert [entry["status"] for entry in ndjson_lines] == ["running", "running", "succeeded"]

    r_ls = runner.invoke(cli_main.app, [*base, "wf", "ls", "--status", "running"])
    assert r_ls.exit_code == 0 and wf_id in r_ls.output

    r_cancel = runner.invoke(cli_main.app, [*base, "wf", "cancel", wf_id])
    assert r_cancel.exit_code == 0 and "status=cancelled" in r_cancel.output

    # Crons CLI
    assert runner.invoke(cli_main.app, [*base, "crons", "ls", "--enabled"]).exit_code == 0
    assert runner.invoke(cli_main.app, [*base, "crons", "ls", "--disabled"]).exit_code == 0
    assert runner.invoke(cli_main.app, [*base, "crons", "get", cron_id]).exit_code == 0
    assert (
        runner.invoke(
            cli_main.app,
            [
                *base,
                "crons",
                "create",
                "nightly",
                "etl",
                "0 2 * * *",
                "--disabled",
                "--misfire-policy",
                "skip",
            ],
        ).exit_code
        == 0
    )
    assert (
        "enabled=False"
        in runner.invoke(cli_main.app, [*base, "crons", "pause", cron_id]).output
    )
    assert (
        "enabled=True"
        in runner.invoke(cli_main.app, [*base, "crons", "resume", cron_id]).output
    )

    r_del = runner.invoke(cli_main.app, [*base, "crons", "delete", cron_id])
    assert r_del.exit_code == 0 and f"deleted id={cron_id}" in r_del.output

    r_del_json = runner.invoke(cli_main.app, [*base, "--json", "crons", "delete", cron_id])
    assert r_del_json.exit_code == 0 and orjson.loads(r_del_json.output) == {
        "deleted": True,
        "id": cron_id,
    }

    r_err = runner.invoke(cli_main.app, [*base, "crons", "get", "missing-id"])
    assert r_err.exit_code == 1
    assert "API error 404" in r_err.output
    assert "Traceback" not in r_err.output
