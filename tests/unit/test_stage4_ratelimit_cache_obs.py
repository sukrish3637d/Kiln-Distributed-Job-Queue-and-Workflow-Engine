import asyncio
import hashlib
import io
import json
import logging
import re
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest
import structlog
import yaml
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from prometheus_client import REGISTRY, generate_latest
from redis.exceptions import NoScriptError

from kiln.auth.cache import VerifiedKeyCache
from kiln.auth.keys import AuthContext, Role, generate_api_key
from kiln.observability.logging import (
    _add_otel_context,
    _redact_sensitive_fields,
    clear_context,
    configure_logging,
)
from kiln.observability.metrics import monitor_event_loop_lag
from kiln.queue.ratelimit import RateLimiter

_REPO_ROOT = Path(__file__).resolve().parents[2]


def test_verified_key_cache_sha256_ttl_lru_invalidation_and_touch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    now = 1000.0
    monkeypatch.setattr("kiln.auth.cache.time.monotonic", lambda: now)

    cache = VerifiedKeyCache(ttl_s=30.0, max_size=2)
    org_a = uuid4()
    org_b = uuid4()

    tok_1 = generate_api_key()
    tok_2 = generate_api_key()
    tok_3 = generate_api_key()
    ctx_1 = AuthContext(org_id=org_a, key_id=uuid4(), role=Role.DEVELOPER)
    ctx_2 = AuthContext(org_id=org_a, key_id=uuid4(), role=Role.ADMIN)
    ctx_3 = AuthContext(org_id=org_b, key_id=uuid4(), role=Role.VIEWER)

    assert cache.get(tok_1) is None
    assert cache.misses == 1 and cache.hits == 0

    cache.put(tok_1, ctx_1)
    expected_digest = hashlib.sha256(tok_1.encode("utf-8")).hexdigest()
    assert len(expected_digest) == 64
    assert list(cache._entries.keys()) == [expected_digest]
    assert tok_1 not in repr(cache._entries)

    assert cache.get(tok_1) == ctx_1
    assert cache.hits == 1

    # Put tok_2, touch tok_1 so tok_2 becomes LRU, then put tok_3 -> tok_2 evicted
    cache.put(tok_2, ctx_2)
    assert cache.get(tok_1) == ctx_1
    cache.put(tok_3, ctx_3)
    assert cache.get(tok_2) is None
    assert cache.get(tok_1) == ctx_1
    assert cache.get(tok_3) == ctx_3

    # TTL expiration
    now += 31.0
    assert cache.get(tok_1) is None
    assert cache.get(tok_3) is None

    # Invalidation by key_id and org_id
    cache.put(tok_1, ctx_1)
    cache.put(tok_2, ctx_2)
    cache.invalidate_key_id(ctx_1.key_id)
    assert cache.get(tok_1) is None
    assert cache.get(tok_2) == ctx_2

    cache.put(tok_1, ctx_1)
    cache.put(tok_3, ctx_3)
    cache.invalidate_org(org_a)
    assert cache.get(tok_1) is None
    assert cache.get(tok_2) is None
    assert cache.get(tok_3) == ctx_3

    # should_touch throttling
    assert cache.should_touch(ctx_3.key_id, 60.0) is True
    assert cache.should_touch(ctx_3.key_id, 60.0) is False
    now += 60.0
    assert cache.should_touch(ctx_3.key_id, 60.0) is True


async def test_rate_limiter_disabled_fallback_fail_open_and_noscript(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    org_id = uuid4()

    disabled = RateLimiter("redis://127.0.0.1:6399/0", enabled=False)
    for _ in range(5):
        dec = await disabled.allow(org_id, rps=1.0, burst=1)
        assert dec.allowed is True
        assert dec.degraded is False

    now = 500.0
    monkeypatch.setattr("kiln.queue.ratelimit.time.monotonic", lambda: now)

    dead_fallback = RateLimiter(
        "redis://127.0.0.1:6399/0",
        enabled=True,
        local_fallback=True,
    )
    d1 = await dead_fallback.allow(org_id, rps=2.0, burst=2)
    d2 = await dead_fallback.allow(org_id, rps=2.0, burst=2)
    d3 = await dead_fallback.allow(org_id, rps=2.0, burst=2)
    assert d1.allowed is True and d1.degraded is True
    assert d2.allowed is True and d2.degraded is True
    assert d3.allowed is False and d3.degraded is True and d3.retry_after_s > 0.0

    # Refill after 1 second
    now += 1.0
    d4 = await dead_fallback.allow(org_id, rps=2.0, burst=2)
    assert d4.allowed is True and d4.degraded is True
    await dead_fallback.close()

    fail_open = RateLimiter(
        "redis://127.0.0.1:6399/0",
        enabled=True,
        local_fallback=False,
    )
    for _ in range(4):
        dec = await fail_open.allow(org_id, rps=1.0, burst=1)
        assert dec.allowed is True
        assert dec.degraded is True
    await fail_open.close()

    # Fake Redis client triggering NoScriptError once, reloading via script_load
    class _FakeRedis:
        def __init__(self) -> None:
            self.load_calls = 0
            self.eval_calls = 0

        async def script_load(self, _script: str) -> str:
            self.load_calls += 1
            return f"sha-{self.load_calls}"

        async def evalsha(self, _sha: str, _numkeys: int, *_args: str) -> list[int]:
            self.eval_calls += 1
            if self.eval_calls == 1:
                raise NoScriptError("NOSCRIPT No matching script")
            return [1, 4, 0]

        async def aclose(self) -> None:
            return None

    fake = _FakeRedis()
    limiter = RateLimiter(enabled=True, client=fake)  # type: ignore[arg-type]
    dec = await limiter.allow(org_id, rps=5.0, burst=5)
    assert dec.allowed is True
    assert dec.degraded is False
    assert dec.remaining == 4
    assert fake.load_calls == 2
    assert fake.eval_calls == 2


def test_structured_logging_redaction_and_otel_trace_injection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    raw_key = generate_api_key()
    event: dict[str, Any] = {
        "event": "auth_attempt",
        "authorization": f"Bearer {raw_key}",
        "api_key": raw_key,
        "key_hash": "$argon2id$secret",
        "password": "hunter2",
        "x_bootstrap_token": "boot-123",
        "client_secret": "shh",
        "bearer": "abc",
        "nested": [{"token": "inner", "msg": f"failed with Bearer {raw_key} and {raw_key}"}],
    }
    redacted = dict(_redact_sensitive_fields(None, "info", event))
    for k in (
        "authorization",
        "api_key",
        "key_hash",
        "password",
        "x_bootstrap_token",
        "client_secret",
        "bearer",
    ):
        assert redacted[k] == "[REDACTED]"
    assert redacted["nested"][0]["token"] == "[REDACTED]"
    assert raw_key not in redacted["nested"][0]["msg"]
    assert "kiln_[REDACTED]" in redacted["nested"][0]["msg"]
    assert "Bearer [REDACTED]" in redacted["nested"][0]["msg"]

    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    tracer = provider.get_tracer("kiln.test")

    with tracer.start_as_current_span("log.trace.test") as span:
        span_ctx = span.get_span_context()
        enriched = dict(_add_otel_context(None, "info", {"event": "in_span"}))
        assert enriched["trace_id"] == f"{span_ctx.trace_id:032x}"
        assert enriched["span_id"] == f"{span_ctx.span_id:016x}"
        assert re.fullmatch(r"[0-9a-f]{32}", enriched["trace_id"])
        assert re.fullmatch(r"[0-9a-f]{16}", enriched["span_id"])

    # JSON renderer end-to-end check
    buf = io.StringIO()
    monkeypatch.setattr("sys.stdout", buf)
    root_logger = logging.getLogger()
    old_handlers = list(root_logger.handlers)
    try:
        configure_logging(service="kiln-unit", json_logs=True, level="INFO")
        log = structlog.get_logger("unit_redaction")
        log.info("secret_check", api_key=raw_key)
        lines = [line for line in buf.getvalue().splitlines() if "secret_check" in line]
        assert lines
        parsed = json.loads(lines[-1])
        assert parsed["service"] == "kiln-unit"
        assert parsed["api_key"] == "[REDACTED]"
        assert raw_key not in lines[-1]
    finally:
        clear_context()
        for h in list(root_logger.handlers):
            if h not in old_handlers:
                root_logger.removeHandler(h)
        structlog.reset_defaults()
        provider.shutdown()


async def test_monitor_event_loop_lag_records_samples_and_stops_cleanly() -> None:
    def _sample_count() -> float:
        text = generate_latest(REGISTRY).decode("utf-8")
        match = re.search(r"^kiln_event_loop_lag_seconds_count\s+([0-9.eE+-]+)$", text, re.M)
        return float(match.group(1)) if match else 0.0

    before = _sample_count()
    stop_event = asyncio.Event()
    task = asyncio.create_task(monitor_event_loop_lag(stop_event, interval_s=0.05))
    await asyncio.sleep(0.18)
    stop_event.set()
    await asyncio.wait_for(task, timeout=1.0)
    after = _sample_count()
    assert after > before


def test_observability_dashboards_and_alerts_match_metrics() -> None:
    valid_tokens: set[str] = set()
    for collector in list(REGISTRY._collector_to_names.keys()):
        name = getattr(collector, "_name", None)
        if isinstance(name, str) and name.startswith("kiln_"):
            valid_tokens.add(name)
            ctype = getattr(collector, "_type", None)
            if ctype == "histogram":
                for suffix in ("_bucket", "_sum", "_count"):
                    valid_tokens.add(name + suffix)
            elif ctype == "counter" and not name.endswith("_total"):
                valid_tokens.add(name + "_total")
            valid_tokens.add(name + "_created")

    ds_path = (
        _REPO_ROOT
        / "deploy"
        / "compose"
        / "grafana"
        / "provisioning"
        / "datasources"
        / "prometheus.yml"
    )
    ds_cfg = yaml.safe_load(ds_path.read_text(encoding="utf-8"))
    ds_uids = {item.get("uid") for item in ds_cfg.get("datasources", [])}
    assert "prometheus" in ds_uids

    dash_dir = (
        _REPO_ROOT / "deploy" / "compose" / "grafana" / "provisioning" / "dashboards" / "json"
    )
    json_files = sorted(dash_dir.glob("*.json"))
    assert len(json_files) == 4

    seen_uids: set[str] = set()
    for jf in json_files:
        raw_text = jf.read_text(encoding="utf-8")
        data = json.loads(raw_text)
        assert data["schemaVersion"] == 39
        uid = data["uid"]
        assert uid not in seen_uids
        seen_uids.add(uid)
        for panel in data["panels"]:
            assert panel["datasource"]["uid"] in ds_uids
        tokens = set(re.findall(r"\bkiln_[a-z0-9_]+\b", raw_text))
        unknown = tokens - valid_tokens
        assert not unknown, f"Unknown metric(s) in {jf.name}: {unknown}"

    alerts_path = _REPO_ROOT / "deploy" / "compose" / "prometheus" / "alerts.yml"
    alert_tokens = set(re.findall(r"\bkiln_[a-z0-9_]+\b", alerts_path.read_text(encoding="utf-8")))
    unknown_alerts = alert_tokens - valid_tokens
    assert not unknown_alerts, f"Unknown metric(s) in alerts.yml: {unknown_alerts}"
