from __future__ import annotations

import contextlib
import time
from collections import OrderedDict
from dataclasses import dataclass
from typing import Any
from uuid import UUID

import redis.asyncio as aioredis
import structlog
from pydantic import BaseModel, ConfigDict
from redis.exceptions import NoScriptError, RedisError

from kiln.observability.metrics import RATELIMIT_DECISIONS_TOTAL, RATELIMIT_DEGRADED_TOTAL
from kiln.observability.tracing import get_tracer

_logger = structlog.get_logger(__name__)

_MAX_LOCAL_BUCKETS = 4096
_WARN_THROTTLE_S = 30.0

_TOKEN_BUCKET_LUA = """
local key = KEYS[1]
local rps = tonumber(ARGV[1])
local burst = tonumber(ARGV[2])
local cost = tonumber(ARGV[3])

local t = redis.call('TIME')
local now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

local vals = redis.call('HMGET', key, 'tokens', 'last_ms')
local tokens = tonumber(vals[1])
local last_ms = tonumber(vals[2])
if tokens == nil or last_ms == nil then
    tokens = burst
    last_ms = now_ms
else
    local elapsed_ms = math.max(0, now_ms - last_ms)
    tokens = math.min(burst, tokens + (elapsed_ms * rps / 1000.0))
    last_ms = now_ms
end

local allowed = 0
local retry_ms = 0
if tokens >= cost then
    tokens = tokens - cost
    allowed = 1
else
    retry_ms = math.ceil((cost - tokens) * 1000.0 / rps)
end

local ttl_ms = math.max(60000, math.ceil((burst / rps) * 2000.0))
redis.call('HSET', key, 'tokens', tostring(tokens), 'last_ms', tostring(last_ms))
redis.call('PEXPIRE', key, ttl_ms)

return {allowed, math.floor(tokens), retry_ms}
"""


class RateLimitDecision(BaseModel):
    """Outcome of a token-bucket rate-limit check."""

    model_config = ConfigDict(frozen=True)

    allowed: bool
    limit: int
    remaining: int
    retry_after_s: float
    degraded: bool


@dataclass(slots=True)
class _LocalBucket:
    tokens: float
    last_t: float


def _rate_limit_key(org_id: UUID) -> str:
    return f"kiln:rl:{org_id}"


class RateLimiter:
    """Atomic Redis Lua token-bucket rate limiter with per-process local fallback."""

    def __init__(
        self,
        redis_url: str | None = None,
        *,
        enabled: bool = True,
        local_fallback: bool = True,
        client: aioredis.Redis | None = None,
    ) -> None:
        self._redis_url = redis_url
        self._enabled = enabled
        self._local_fallback = local_fallback
        self._client = client
        self._owns_client = client is None
        self._script_sha: str | None = None
        self._local_buckets: OrderedDict[UUID, _LocalBucket] = OrderedDict()
        self._last_warn_t: float = -_WARN_THROTTLE_S

    def _ensure_client(self) -> aioredis.Redis | None:
        if self._client is None and self._redis_url is not None:
            self._client = aioredis.from_url(
                self._redis_url,
                decode_responses=True,
                socket_connect_timeout=0.5,
                socket_timeout=2.0,
            )
            self._owns_client = True
        return self._client

    def _log_degraded_warning(self, error: Exception) -> None:
        now = time.monotonic()
        if now - self._last_warn_t >= _WARN_THROTTLE_S:
            self._last_warn_t = now
            _logger.warning(
                "rate_limit_redis_degraded",
                local_fallback=self._local_fallback,
                error=str(error),
            )

    def _allow_local(
        self,
        org_id: UUID,
        *,
        rps: float,
        burst: int,
        cost: float,
    ) -> RateLimitDecision:
        now = time.monotonic()
        bucket = self._local_buckets.get(org_id)
        if bucket is None:
            if len(self._local_buckets) >= _MAX_LOCAL_BUCKETS:
                self._local_buckets.popitem(last=False)
            bucket = _LocalBucket(tokens=float(burst), last_t=now)
            self._local_buckets[org_id] = bucket
        else:
            self._local_buckets.move_to_end(org_id)
            elapsed = max(0.0, now - bucket.last_t)
            bucket.tokens = min(float(burst), bucket.tokens + (elapsed * rps))
            bucket.last_t = now

        if bucket.tokens >= cost:
            bucket.tokens -= cost
            return RateLimitDecision(
                allowed=True,
                limit=burst,
                remaining=max(0, int(bucket.tokens)),
                retry_after_s=0.0,
                degraded=True,
            )

        retry_after_s = max(0.0, (cost - bucket.tokens) / rps)
        return RateLimitDecision(
            allowed=False,
            limit=burst,
            remaining=max(0, int(bucket.tokens)),
            retry_after_s=retry_after_s,
            degraded=True,
        )

    async def start(self) -> None:
        """Initialize Redis client and pre-load the Lua script best-effort."""
        if not self._enabled:
            return
        client = self._ensure_client()
        if client is None:
            return
        try:
            self._script_sha = str(await client.script_load(_TOKEN_BUCKET_LUA))
        except (RedisError, OSError, TimeoutError) as exc:
            self._script_sha = None
            self._log_degraded_warning(exc)

    async def close(self) -> None:
        """Close the owned Redis connection cleanly."""
        if self._client is not None and self._owns_client:
            with contextlib.suppress(RedisError, OSError):
                await self._client.aclose()
        self._script_sha = None

    async def _eval_redis(
        self,
        client: aioredis.Redis,
        key: str,
        *,
        rps: float,
        burst: int,
        cost: float,
    ) -> list[Any]:
        sha = self._script_sha
        if sha is None:
            sha = str(await client.script_load(_TOKEN_BUCKET_LUA))
            self._script_sha = sha

        try:
            raw = await client.evalsha(sha, 1, key, str(rps), str(burst), str(cost))
        except NoScriptError:
            sha = str(await client.script_load(_TOKEN_BUCKET_LUA))
            self._script_sha = sha
            raw = await client.evalsha(sha, 1, key, str(rps), str(burst), str(cost))

        if not isinstance(raw, list) or len(raw) != 3:
            raise ValueError(f"Unexpected Redis token-bucket response: {raw!r}")
        return raw

    def _record_decision(self, decision: RateLimitDecision) -> RateLimitDecision:
        RATELIMIT_DECISIONS_TOTAL.labels(
            allowed=str(decision.allowed).lower(),
            degraded=str(decision.degraded).lower(),
        ).inc()
        if decision.degraded:
            RATELIMIT_DEGRADED_TOTAL.inc()
        return decision

    async def allow(
        self,
        org_id: UUID,
        *,
        rps: float,
        burst: int,
        cost: float = 1.0,
    ) -> RateLimitDecision:
        """Consume `cost` tokens for `org_id`, falling back gracefully if Redis is unavailable."""
        if rps <= 0:
            raise ValueError("rps must be > 0")
        if burst < 1:
            raise ValueError("burst must be >= 1")
        if cost < 0:
            raise ValueError("cost must be >= 0")

        if not self._enabled:
            return RateLimitDecision(
                allowed=True,
                limit=burst,
                remaining=burst,
                retry_after_s=0.0,
                degraded=False,
            )

        client = self._ensure_client()
        if client is None:
            if self._local_fallback:
                return self._record_decision(
                    self._allow_local(org_id, rps=rps, burst=burst, cost=cost)
                )
            return self._record_decision(
                RateLimitDecision(
                    allowed=True,
                    limit=burst,
                    remaining=burst,
                    retry_after_s=0.0,
                    degraded=True,
                )
            )

        key = _rate_limit_key(org_id)
        try:
            tracer = get_tracer("kiln.ratelimit")
            with tracer.start_as_current_span(
                "redis.ratelimit.allow",
                attributes={"kiln.org_id": str(org_id)},
            ):
                res = await self._eval_redis(client, key, rps=rps, burst=burst, cost=cost)
            allowed = int(res[0]) == 1
            remaining = max(0, int(res[1]))
            retry_ms = max(0, int(res[2]))
            return self._record_decision(
                RateLimitDecision(
                    allowed=allowed,
                    limit=burst,
                    remaining=remaining,
                    retry_after_s=retry_ms / 1000.0,
                    degraded=False,
                )
            )
        except (RedisError, OSError, TimeoutError, ValueError) as exc:
            self._log_degraded_warning(exc)
            if self._local_fallback:
                return self._record_decision(
                    self._allow_local(org_id, rps=rps, burst=burst, cost=cost)
                )
            return self._record_decision(
                RateLimitDecision(
                    allowed=True,
                    limit=burst,
                    remaining=burst,
                    retry_after_s=0.0,
                    degraded=True,
                )
            )
