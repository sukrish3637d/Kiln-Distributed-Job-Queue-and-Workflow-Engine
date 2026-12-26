import math
import random
from datetime import UTC, datetime, timedelta, timezone
from typing import Any
from uuid import uuid4

import httpx
import orjson
import pytest
from kiln_sdk import Client, Retry
from typer.testing import CliRunner

import kiln.cli.main as cli_main
from kiln.api.errors import ProblemDetailError
from kiln.api.pagination import decode_cursor, encode_cursor
from kiln.queue.retry import (
    DEFAULT_RETRY_BASE_S,
    DEFAULT_RETRY_CAP_S,
    compute_backoff_s,
    resolve_retry_params,
)


@pytest.mark.parametrize(
    ("attempt", "base_s", "cap_s", "retry_after_s"),
    [
        (0, 2.0, 600.0, None),
        (-1, 2.0, 600.0, None),
        (1, 0.0, 600.0, None),
        (1, -1.0, 600.0, None),
        (1, float("nan"), 600.0, None),
        (1, float("inf"), 600.0, None),
        (1, 2.0, 0.0, None),
        (1, 2.0, -5.0, None),
        (1, 2.0, float("nan"), None),
        (1, 2.0, float("inf"), None),
        (1, 2.0, 600.0, float("nan")),
        (1, 2.0, 600.0, float("inf")),
        (1, 2.0, 600.0, float("-inf")),
    ],
)
def test_compute_backoff_rejects_invalid_inputs(
    attempt: int,
    base_s: float,
    cap_s: float,
    retry_after_s: float | None,
) -> None:
    with pytest.raises(ValueError):
        compute_backoff_s(
            attempt,
            base_s=base_s,
            cap_s=cap_s,
            retry_after_s=retry_after_s,
        )


def test_compute_backoff_retry_after_override() -> None:
    assert compute_backoff_s(1, retry_after_s=0) == 0.0
    assert compute_backoff_s(3, retry_after_s=0.0) == 0.0
    assert compute_backoff_s(2, retry_after_s=7.5) == 7.5
    assert compute_backoff_s(1, retry_after_s=-3.0) == 0.0


def test_compute_backoff_seeded_bounds_and_exponent_cap() -> None:
    rng = random.Random(42)
    base_s = 2.0
    cap_s = 60.0
    for attempt in range(1, 11):
        delay = compute_backoff_s(attempt, base_s=base_s, cap_s=cap_s, rng=rng)
        ceiling = min(cap_s, base_s * (2.0 ** (attempt - 1)))
        assert 0.0 <= delay <= ceiling

    huge_delay = compute_backoff_s(100, base_s=base_s, cap_s=cap_s, rng=rng)
    assert math.isfinite(huge_delay)
    assert 0.0 <= huge_delay <= cap_s


def test_resolve_retry_params_precedence() -> None:
    assert resolve_retry_params(
        job_base_s=None,
        job_cap_s=None,
        queue_base_s=None,
        queue_cap_s=None,
    ) == (DEFAULT_RETRY_BASE_S, DEFAULT_RETRY_CAP_S)

    assert resolve_retry_params(
        job_base_s=None,
        job_cap_s=None,
        queue_base_s=5.0,
        queue_cap_s=120.0,
    ) == (5.0, 120.0)

    assert resolve_retry_params(
        job_base_s=10.0,
        job_cap_s=None,
        queue_base_s=5.0,
        queue_cap_s=30.0,
    ) == (10.0, 30.0)

    assert resolve_retry_params(
        job_base_s=50.0,
        job_cap_s=None,
        queue_base_s=5.0,
        queue_cap_s=30.0,
    ) == (50.0, 50.0)

    assert resolve_retry_params(
        job_base_s=1.5,
        job_cap_s=45.0,
        queue_base_s=5.0,
        queue_cap_s=120.0,
    ) == (1.5, 45.0)


def test_retry_exception_validation() -> None:
    assert Retry().after is None
    assert Retry(after=0).after == 0
    assert Retry(after=0.5).after == 0.5
    assert Retry(after=12).after == 12

    for bad in (-0.1, -5, float("nan"), float("inf"), float("-inf")):
        with pytest.raises(ValueError):
            Retry(after=bad)


def test_cursor_encode_decode_round_trip() -> None:
    ist = timezone(timedelta(hours=5, minutes=30))
    ts = datetime(2026, 12, 26, 15, 30, 45, 123456, tzinfo=ist)
    item_id = uuid4()

    token = encode_cursor(ts, item_id)
    assert "=" not in token

    decoded_ts, decoded_id = decode_cursor(token)
    assert decoded_ts == ts.astimezone(UTC)
    assert decoded_ts.tzinfo == UTC
    assert decoded_id == item_id


@pytest.mark.parametrize(
    "bad_token",
    [
        "",
        "not!base64!",
        "YWJj",  # valid base64, invalid JSON
        "e30",  # {} missing ts/id
        "eyJ0cyI6ICJub3QtYS1kYXRlIiwgImlkIjogIjAwMDAwMDAwLTAwMDAtMDAwMC0wMDAwLTAwMDAwMDAwMDAwMCJ9",
        "eyJ0cyI6ICIyMDI2LTEyLTI2VDAwOjAwOjAwKzAwOjAwIiwgImlkIjogIm5vdC1hLXV1aWQifQ",
    ],
)
def test_cursor_decode_rejects_malformed(bad_token: str) -> None:
    with pytest.raises(ProblemDetailError) as exc_info:
        decode_cursor(bad_token)
    assert exc_info.value.status_code == 400


def test_cli_help_and_missing_api_key(monkeypatch: pytest.MonkeyPatch) -> None:
    runner = CliRunner()
    monkeypatch.delenv("KILN_API_KEY", raising=False)

    help_res = runner.invoke(cli_main.app, ["--help"])
    assert help_res.exit_code == 0
    assert "jobs" in help_res.stdout
    assert "dlq" in help_res.stdout

    missing_res = runner.invoke(cli_main.app, ["queues", "ls"])
    assert missing_res.exit_code == 1
    assert "API key is required" in missing_res.stderr


def test_cli_commands_with_mock_transport(monkeypatch: pytest.MonkeyPatch) -> None:
    runner = CliRunner()
    calls: list[tuple[str, str, Any]] = []
    job_id = str(uuid4())
    worker_id = str(uuid4())

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.headers["authorization"] == "Bearer test-token"
        body = orjson.loads(request.content) if request.content else None
        calls.append((request.method, request.url.path, body))

        if request.method == "POST" and request.url.path == "/v1/jobs":
            headers = {}
            if body and body.get("idempotency_key") == "dup-key":
                headers["Kiln-Idempotent-Replay"] = "true"
            return httpx.Response(
                200 if headers else 201,
                headers=headers,
                json={"id": job_id, "queue": body["queue"], "status": "pending"},
            )
        if request.method == "GET" and request.url.path == f"/v1/jobs/{job_id}":
            return httpx.Response(
                200,
                json={
                    "id": job_id,
                    "queue": "emails",
                    "status": "succeeded",
                    "attempt_count": 1,
                    "attempts": [{"attempt_no": 1}],
                },
            )
        if request.method == "GET" and request.url.path == "/v1/jobs":
            assert request.url.params["queue"] == "emails"
            assert request.url.params["status"] == "dead"
            return httpx.Response(
                200,
                json={
                    "items": [
                        {
                            "id": job_id,
                            "queue": "emails",
                            "status": "dead",
                            "attempt_count": 3,
                        }
                    ],
                    "next_cursor": "cur-1",
                },
            )
        if request.method == "POST" and request.url.path == f"/v1/jobs/{job_id}:cancel":
            return httpx.Response(
                200,
                json={"id": job_id, "status": "cancelled", "cancel_requested": True},
            )
        if request.method == "POST" and request.url.path == f"/v1/jobs/{job_id}:retry":
            return httpx.Response(
                200,
                json={"id": job_id, "queue": "emails", "status": "pending"},
            )
        if request.method == "GET" and request.url.path == "/v1/dlq":
            return httpx.Response(
                200,
                json={
                    "items": [
                        {
                            "job_id": job_id,
                            "queue": "emails",
                            "attempts": 3,
                            "reason": "boom",
                        }
                    ],
                    "next_cursor": None,
                },
            )
        if request.method == "GET" and request.url.path == f"/v1/dlq/{job_id}":
            return httpx.Response(
                200,
                json={"job_id": job_id, "queue": "emails", "reason": "boom"},
            )
        if request.method == "POST" and request.url.path == f"/v1/dlq/{job_id}:discard":
            return httpx.Response(
                200,
                json={
                    "job_id": job_id,
                    "queue": "emails",
                    "discarded_at": "2026-12-26T00:00:00Z",
                },
            )
        if request.method == "GET" and request.url.path == "/v1/queues":
            return httpx.Response(
                200,
                json=[
                    {
                        "name": "emails",
                        "paused": False,
                        "max_concurrency": 10,
                        "retry_base_s": 2.0,
                        "retry_cap_s": 600.0,
                    }
                ],
            )
        if request.method == "POST" and request.url.path == "/v1/queues":
            return httpx.Response(
                201,
                json={"name": body["name"], "paused": False, "max_concurrency": 10},
            )
        if request.method == "PATCH" and request.url.path == "/v1/queues/emails":
            return httpx.Response(
                200,
                json={"name": "emails", "paused": body["paused"]},
            )
        if request.method == "GET" and request.url.path == "/v1/queues/emails/stats":
            return httpx.Response(
                200,
                json={
                    "queue": "emails",
                    "depths": {"pending": 2, "running": 1, "scheduled": 0, "dead": 0},
                    "dlq_depth": 1,
                },
            )
        if request.method == "GET" and request.url.path == "/v1/workers":
            return httpx.Response(
                200,
                json=[
                    {
                        "id": worker_id,
                        "hostname": "worker-1",
                        "pid": 42,
                        "queues": ["emails"],
                        "last_heartbeat_at": "2026-12-26T00:00:00Z",
                    }
                ],
            )
        if request.method == "GET" and request.url.path == "/v1/jobs/missing":
            return httpx.Response(
                404,
                headers={"content-type": "application/problem+json"},
                json={"title": "Not Found", "status": 404, "detail": "Job 'missing' not found."},
            )
        raise AssertionError(f"Unexpected request: {request.method} {request.url}")

    transport = httpx.MockTransport(handler)
    monkeypatch.setattr(
        cli_main,
        "_build_client",
        lambda cfg: Client(cfg.base_url, cfg.api_key or "test-token", transport=transport),
    )

    enq = runner.invoke(
        cli_main.app,
        ["jobs", "enqueue", "emails", '{"to":"a@b.com"}', "--idempotency-key", "dup-key"],
    )
    assert enq.exit_code == 0
    assert "replayed=true" in enq.stdout

    get_res = runner.invoke(cli_main.app, ["jobs", "get", job_id])
    assert get_res.exit_code == 0
    assert f"id={job_id}" in get_res.stdout

    list_res = runner.invoke(
        cli_main.app, ["jobs", "list", "--queue", "emails", "--status", "dead"]
    )
    assert list_res.exit_code == 0
    assert "next_cursor=cur-1" in list_res.stdout

    cancel_res = runner.invoke(cli_main.app, ["jobs", "cancel", job_id])
    assert cancel_res.exit_code == 0
    assert "status=cancelled" in cancel_res.stdout

    retry_res = runner.invoke(cli_main.app, ["jobs", "retry", job_id])
    assert retry_res.exit_code == 0
    assert "status=pending" in retry_res.stdout

    dlq_list_res = runner.invoke(cli_main.app, ["dlq", "list"])
    assert dlq_list_res.exit_code == 0
    assert job_id in dlq_list_res.stdout

    dlq_inspect_res = runner.invoke(cli_main.app, ["dlq", "inspect", job_id])
    assert dlq_inspect_res.exit_code == 0
    assert "reason=boom" in dlq_inspect_res.stdout

    dlq_retry_res = runner.invoke(cli_main.app, ["dlq", "retry", job_id])
    assert dlq_retry_res.exit_code == 0
    assert calls[-1] == ("POST", f"/v1/jobs/{job_id}:retry", None)

    dlq_discard_res = runner.invoke(cli_main.app, ["dlq", "discard", job_id])
    assert dlq_discard_res.exit_code == 0
    assert "discarded_at=" in dlq_discard_res.stdout

    q_ls = runner.invoke(cli_main.app, ["queues", "ls"])
    assert q_ls.exit_code == 0
    assert "emails" in q_ls.stdout

    q_create = runner.invoke(
        cli_main.app, ["queues", "create", "emails", "--max-concurrency", "10"]
    )
    assert q_create.exit_code == 0
    assert "max_concurrency=10" in q_create.stdout

    q_pause = runner.invoke(cli_main.app, ["queues", "pause", "emails"])
    assert q_pause.exit_code == 0
    assert calls[-1] == ("PATCH", "/v1/queues/emails", {"paused": True})

    q_resume = runner.invoke(cli_main.app, ["queues", "resume", "emails"])
    assert q_resume.exit_code == 0
    assert calls[-1] == ("PATCH", "/v1/queues/emails", {"paused": False})

    q_stats = runner.invoke(cli_main.app, ["--json", "queues", "stats", "emails"])
    assert q_stats.exit_code == 0
    parsed_stats = orjson.loads(q_stats.stdout)
    assert parsed_stats["dlq_depth"] == 1

    w_ls = runner.invoke(cli_main.app, ["workers", "ls"])
    assert w_ls.exit_code == 0
    assert worker_id in w_ls.stdout

    err_res = runner.invoke(cli_main.app, ["jobs", "get", "missing"])
    assert err_res.exit_code == 1
    assert "API error 404 (Not Found): Job 'missing' not found." in err_res.stderr
    assert "Traceback" not in err_res.stderr
