import asyncio
import contextlib
import time
from uuid import UUID

import redis.asyncio as aioredis
import structlog
from redis.exceptions import RedisError

from kiln.observability.metrics import WAKEUP_DEGRADED_TOTAL
from kiln.observability.tracing import get_tracer

_logger = structlog.get_logger(__name__)


def channel_name(org_id: UUID, queue: str) -> str:
    """Return the Redis pub/sub channel name for a tenant queue."""
    return f"kiln:wake:{org_id}:{queue}"


class WakeupBus:
    """Best-effort Redis pub/sub wake-up bus for low-latency job claiming."""

    def __init__(self, redis_url: str, *, poll_interval_s: float = 1.0) -> None:
        self._poll_interval_s = poll_interval_s
        self._redis: aioredis.Redis = aioredis.from_url(
            redis_url,
            decode_responses=True,
            socket_connect_timeout=0.5,
            socket_timeout=2.0,
        )

    async def publish(self, org_id: UUID, queue: str) -> None:
        """Publish a wake-up signal for `(org_id, queue)`, ignoring Redis errors."""
        channel = channel_name(org_id, queue)
        tracer = get_tracer("kiln.wakeup")
        with tracer.start_as_current_span(
            "redis.wakeup.publish",
            attributes={"kiln.org_id": str(org_id), "kiln.queue": queue},
        ):
            try:
                await self._redis.publish(channel, "1")
            except (RedisError, OSError, TimeoutError) as exc:
                WAKEUP_DEGRADED_TOTAL.inc()
                _logger.warning(
                    "wakeup_publish_failed",
                    org_id=str(org_id),
                    queue=queue,
                    error=str(exc),
                )

    async def wait_for_wake(
        self,
        org_id: UUID,
        queues: list[str],
        timeout_s: float,
    ) -> None:
        """Wait up to `min(timeout_s, poll_interval_s)` for a queue wake-up message."""
        wait_s = min(timeout_s, self._poll_interval_s)
        if wait_s <= 0:
            return
        if not queues:
            await asyncio.sleep(wait_s)
            return

        channels = [channel_name(org_id, queue) for queue in queues]
        deadline = time.monotonic() + wait_s
        pubsub = self._redis.pubsub()

        try:
            await pubsub.subscribe(*channels)
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return
                message = await pubsub.get_message(
                    ignore_subscribe_messages=True,
                    timeout=remaining,
                )
                if message is not None and message.get("type") == "message":
                    return
        except (RedisError, OSError, TimeoutError) as exc:
            WAKEUP_DEGRADED_TOTAL.inc()
            _logger.warning(
                "wakeup_subscribe_failed",
                org_id=str(org_id),
                queues=queues,
                error=str(exc),
            )
            remaining = deadline - time.monotonic()
            if remaining > 0:
                await asyncio.sleep(remaining)
        finally:
            with contextlib.suppress(RedisError, OSError):
                await pubsub.unsubscribe(*channels)
            with contextlib.suppress(RedisError, OSError):
                await pubsub.aclose()

    async def close(self) -> None:
        """Close underlying Redis connections."""
        with contextlib.suppress(RedisError, OSError):
            await self._redis.aclose()
