import asyncio
import contextlib
import signal
import time
from collections.abc import Awaitable, Callable

import asyncpg
import structlog

from kiln.config import Settings
from kiln.observability.logging import configure_logging
from kiln.observability.metrics import (
    SCHEDULER_IS_LEADER,
    SCHEDULER_ITEMS_PROCESSED_TOTAL,
    SCHEDULER_SWEEP_DURATION_SECONDS,
    SCHEDULER_SWEEP_TOTAL,
    monitor_event_loop_lag,
    start_metrics_http_server,
)
from kiln.observability.tracing import init_tracing, shutdown_tracing
from kiln.queue.wakeup import WakeupBus
from kiln.scheduler.cleanup import cleanup_expired_idempotency_keys
from kiln.scheduler.cron import fire_due_crons
from kiln.scheduler.dag import advance_pending_workflows
from kiln.scheduler.leader import LeaderElector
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
    """Runs reaper, promoter, cron, DAG advancement, and cleanup loops with optional HA election."""

    def __init__(
        self,
        pool: asyncpg.Pool,
        wakeup: WakeupBus | None,
        settings: Settings,
        *,
        leader_elector: LeaderElector | None = None,
        use_leader_election: bool = False,
    ) -> None:
        self._pool = pool
        self._wakeup = wakeup
        self._settings = settings
        if leader_elector is not None:
            self._leader_elector: LeaderElector | None = leader_elector
        elif use_leader_election:
            self._leader_elector = LeaderElector(
                dsn=settings.database_url,
                lock_key=settings.leader_lock_key,
                retry_interval_s=settings.leader_retry_interval_s,
                statement_cache_size=settings.db_statement_cache_size,
            )
        else:
            self._leader_elector = None

    @property
    def is_leader(self) -> bool:
        if self._leader_elector is None:
            return True
        return self._leader_elector.is_leader

    async def _reap_once(self) -> int:
        reaped = await reap_expired_leases(
            self._pool,
            batch_size=self._settings.reaper_batch_size,
            wakeup=self._wakeup,
        )
        if reaped:
            _logger.info("scheduler_reaped_expired_leases", count=len(reaped))
        return len(reaped)

    async def _promote_once(self) -> int:
        promoted = await promote_due_jobs(
            self._pool,
            batch_size=self._settings.promote_batch_size,
            wakeup=self._wakeup,
        )
        if promoted:
            _logger.info("scheduler_promoted_due_jobs", count=len(promoted))
        return len(promoted)

    async def _cron_once(self) -> int:
        fired = await fire_due_crons(
            self._pool,
            batch_size=self._settings.cron_batch_size,
            wakeup=self._wakeup,
        )
        if fired:
            _logger.info("scheduler_fired_crons", count=len(fired))
        return len(fired)

    async def _dag_once(self) -> int:
        advanced = await advance_pending_workflows(
            self._pool,
            batch_size=self._settings.dag_advance_batch_size,
            wakeup=self._wakeup,
        )
        if advanced:
            _logger.info("scheduler_advanced_workflows", count=advanced)
        return advanced

    async def _cleanup_once(self) -> int:
        cleared = await cleanup_expired_idempotency_keys(
            self._pool,
            retention_days=self._settings.idem_retention_days,
            batch_size=self._settings.idem_cleanup_batch_size,
        )
        if cleared:
            _logger.info("scheduler_cleaned_idempotency_keys", count=cleared)
        return cleared

    async def _run_loop(
        self,
        stop_event: asyncio.Event,
        *,
        name: str,
        interval_s: float,
        batch_size: int,
        tick: Callable[[], Awaitable[int]],
    ) -> None:
        while not stop_event.is_set():
            processed = 0
            start_t = time.monotonic()
            sweep_status = "ok"
            try:
                processed = await tick()
            except Exception as exc:
                sweep_status = "error"
                _logger.exception(f"scheduler_{name}_failed", error=str(exc))
            finally:
                elapsed = max(0.0, time.monotonic() - start_t)
                SCHEDULER_SWEEP_DURATION_SECONDS.labels(loop=name).observe(elapsed)
                SCHEDULER_SWEEP_TOTAL.labels(loop=name, status=sweep_status).inc()
                if processed > 0:
                    SCHEDULER_ITEMS_PROCESSED_TOTAL.labels(loop=name).inc(processed)

            if processed >= batch_size and batch_size > 0:
                await asyncio.sleep(0)
                continue

            try:
                await asyncio.wait_for(stop_event.wait(), timeout=interval_s)
                return
            except TimeoutError:
                continue

    async def _run_active_loops(self, term_stop: asyncio.Event) -> None:
        await asyncio.gather(
            self._run_loop(
                term_stop,
                name="reap",
                interval_s=self._settings.reaper_interval_s,
                batch_size=self._settings.reaper_batch_size,
                tick=self._reap_once,
            ),
            self._run_loop(
                term_stop,
                name="promote",
                interval_s=self._settings.promote_interval_s,
                batch_size=self._settings.promote_batch_size,
                tick=self._promote_once,
            ),
            self._run_loop(
                term_stop,
                name="cron",
                interval_s=self._settings.cron_interval_s,
                batch_size=self._settings.cron_batch_size,
                tick=self._cron_once,
            ),
            self._run_loop(
                term_stop,
                name="dag",
                interval_s=self._settings.dag_advance_interval_s,
                batch_size=self._settings.dag_advance_batch_size,
                tick=self._dag_once,
            ),
            self._run_loop(
                term_stop,
                name="cleanup",
                interval_s=self._settings.idem_cleanup_interval_s,
                batch_size=self._settings.idem_cleanup_batch_size,
                tick=self._cleanup_once,
            ),
        )

    async def _leader_health_loop(
        self,
        elector: LeaderElector,
        term_stop: asyncio.Event,
    ) -> None:
        while not term_stop.is_set():
            try:
                await asyncio.wait_for(
                    term_stop.wait(),
                    timeout=self._settings.leader_retry_interval_s,
                )
                return
            except TimeoutError:
                if not await elector.check_alive():
                    term_stop.set()
                    return

    async def _forward_stop(
        self,
        stop_event: asyncio.Event,
        term_stop: asyncio.Event,
    ) -> None:
        await stop_event.wait()
        term_stop.set()

    async def run(self, stop_event: asyncio.Event) -> None:
        """Run scheduler loops (directly or gated behind `LeaderElector`) until `stop_event`."""
        if self._leader_elector is None:
            SCHEDULER_IS_LEADER.set(1)
            try:
                await self._run_active_loops(stop_event)
            finally:
                SCHEDULER_IS_LEADER.set(0)
            return

        elector = self._leader_elector
        SCHEDULER_IS_LEADER.set(0)
        try:
            while not stop_event.is_set():
                if not await elector.try_acquire():
                    SCHEDULER_IS_LEADER.set(0)
                    try:
                        await asyncio.wait_for(
                            stop_event.wait(),
                            timeout=self._settings.leader_retry_interval_s,
                        )
                        return
                    except TimeoutError:
                        continue

                SCHEDULER_IS_LEADER.set(1)
                term_stop = asyncio.Event()
                forward_task = asyncio.create_task(self._forward_stop(stop_event, term_stop))
                try:
                    await asyncio.gather(
                        self._run_active_loops(term_stop),
                        self._leader_health_loop(elector, term_stop),
                    )
                finally:
                    SCHEDULER_IS_LEADER.set(0)
                    term_stop.set()
                    forward_task.cancel()
                    with contextlib.suppress(asyncio.CancelledError):
                        await forward_task
                    await elector.release()
        finally:
            SCHEDULER_IS_LEADER.set(0)
            await elector.release()


async def serve(settings: Settings | None = None) -> None:
    """Run the scheduler process with advisory-lock leader election until SIGINT/SIGTERM."""
    resolved_settings = settings if settings is not None else Settings()
    configure_logging(
        service="kiln-scheduler",
        json_logs=resolved_settings.log_json,
        level=resolved_settings.log_level,
    )
    if resolved_settings.metrics_enabled:
        start_metrics_http_server(resolved_settings.metrics_port_scheduler)
    tracer_provider = init_tracing(
        service_name=f"{resolved_settings.otel_service_name}-scheduler",
        enabled=resolved_settings.otel_enabled,
        otlp_endpoint=resolved_settings.otel_exporter_otlp_endpoint,
    )

    pool = await create_pool(resolved_settings)
    wakeup = WakeupBus(
        resolved_settings.redis_url,
        poll_interval_s=resolved_settings.claim_poll_interval_s,
    )
    leader_elector = LeaderElector(
        dsn=resolved_settings.database_url,
        lock_key=resolved_settings.leader_lock_key,
        retry_interval_s=resolved_settings.leader_retry_interval_s,
        statement_cache_size=resolved_settings.db_statement_cache_size,
    )
    runner = SchedulerRunner(
        pool=pool,
        wakeup=wakeup,
        settings=resolved_settings,
        leader_elector=leader_elector,
    )

    stop_event = asyncio.Event()
    _install_signal_handlers(asyncio.get_running_loop(), stop_event)
    lag_task = asyncio.create_task(
        monitor_event_loop_lag(
            stop_event,
            interval_s=resolved_settings.event_loop_lag_interval_s,
        )
    )

    _logger.info(
        "scheduler_started",
        reaper_interval_s=resolved_settings.reaper_interval_s,
        promote_interval_s=resolved_settings.promote_interval_s,
        cron_interval_s=resolved_settings.cron_interval_s,
        dag_advance_interval_s=resolved_settings.dag_advance_interval_s,
        leader_lock_key=resolved_settings.leader_lock_key,
    )
    try:
        await runner.run(stop_event)
    finally:
        _logger.info("scheduler_stopping")
        stop_event.set()
        with contextlib.suppress(asyncio.CancelledError):
            await lag_task
        await wakeup.close()
        await pool.close()
        shutdown_tracing(tracer_provider)


def main() -> None:
    """CLI entrypoint for `python -m kiln.scheduler.runner`."""
    with contextlib.suppress(KeyboardInterrupt):
        asyncio.run(serve())


if __name__ == "__main__":
    main()
