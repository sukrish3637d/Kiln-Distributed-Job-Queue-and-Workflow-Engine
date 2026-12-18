import asyncio
import contextlib
import signal
from collections.abc import Awaitable, Callable

import asyncpg
import structlog

from kiln.config import Settings
from kiln.queue.wakeup import WakeupBus
from kiln.scheduler.promote import promote_due_jobs
from kiln.scheduler.reaper import reap_expired_leases
from kiln.store.pool import create_pool

_logger = structlog.get_logger(__name__)


def _install_signal_handlers(
    loop: asyncio.AbstractEventLoop,
    stop_event: asyncio.Event,
) -> None:
    signals = [signal.SIGINT]
    if hasattr(signal, "SIGTERM"):
        signals.append(signal.SIGTERM)

    for sig in signals:
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            signal.signal(sig, lambda *_args: loop.call_soon_threadsafe(stop_event.set))


class SchedulerRunner:
    """Runs periodic lease-reaper and due-job-promoter loops concurrently."""

    def __init__(
        self,
        pool: asyncpg.Pool,
        wakeup: WakeupBus | None,
        settings: Settings,
    ) -> None:
        self._pool = pool
        self._wakeup = wakeup
        self._settings = settings

    async def _reap_once(self) -> None:
        reaped = await reap_expired_leases(
            self._pool,
            batch_size=self._settings.reaper_batch_size,
        )
        if reaped:
            _logger.info("scheduler_reaped_expired_leases", count=len(reaped))

    async def _promote_once(self) -> None:
        promoted = await promote_due_jobs(
            self._pool,
            batch_size=self._settings.promote_batch_size,
            wakeup=self._wakeup,
        )
        if promoted:
            _logger.info("scheduler_promoted_due_jobs", count=len(promoted))

    async def _run_loop(
        self,
        stop_event: asyncio.Event,
        *,
        name: str,
        interval_s: float,
        tick: Callable[[], Awaitable[None]],
    ) -> None:
        while not stop_event.is_set():
            try:
                await tick()
            except Exception as exc:
                _logger.exception(f"scheduler_{name}_failed", error=str(exc))

            try:
                await asyncio.wait_for(stop_event.wait(), timeout=interval_s)
                return
            except TimeoutError:
                continue

    async def _reap_loop(self, stop_event: asyncio.Event) -> None:
        await self._run_loop(
            stop_event,
            name="reap",
            interval_s=self._settings.reaper_interval_s,
            tick=self._reap_once,
        )

    async def _promote_loop(self, stop_event: asyncio.Event) -> None:
        await self._run_loop(
            stop_event,
            name="promote",
            interval_s=self._settings.promote_interval_s,
            tick=self._promote_once,
        )

    async def run(self, stop_event: asyncio.Event) -> None:
        """Run the reaper and promoter loops until `stop_event` is set."""
        await asyncio.gather(
            self._reap_loop(stop_event),
            self._promote_loop(stop_event),
        )


async def serve(settings: Settings | None = None) -> None:
    """Run the scheduler process until SIGINT or SIGTERM."""
    resolved_settings = settings if settings is not None else Settings()
    pool = await create_pool(resolved_settings)
    wakeup = WakeupBus(
        resolved_settings.redis_url,
        poll_interval_s=resolved_settings.claim_poll_interval_s,
    )
    runner = SchedulerRunner(pool=pool, wakeup=wakeup, settings=resolved_settings)

    stop_event = asyncio.Event()
    _install_signal_handlers(asyncio.get_running_loop(), stop_event)

    _logger.info(
        "scheduler_started",
        reaper_interval_s=resolved_settings.reaper_interval_s,
        promote_interval_s=resolved_settings.promote_interval_s,
    )
    try:
        await runner.run(stop_event)
    finally:
        _logger.info("scheduler_stopping")
        await wakeup.close()
        await pool.close()


def main() -> None:
    """CLI entrypoint for `python -m kiln.scheduler.runner`."""
    with contextlib.suppress(KeyboardInterrupt):
        asyncio.run(serve())


if __name__ == "__main__":
    main()
