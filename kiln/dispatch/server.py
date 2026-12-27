import asyncio
import contextlib
import signal
from typing import Any

import asyncpg
import grpc
import structlog

from kiln.config import Settings
from kiln.dispatch.servicer import DispatcherServicer
from kiln.observability.logging import configure_logging
from kiln.observability.metrics import monitor_event_loop_lag, start_metrics_http_server
from kiln.observability.tracing import (
    create_grpc_server_interceptors,
    init_tracing,
    shutdown_tracing,
)
from kiln.queue.wakeup import WakeupBus
from kiln.store.pool import create_pool
from kiln.v1 import dispatcher_pb2_grpc

_logger = structlog.get_logger(__name__)


def bind_grpc_server(
    pool: asyncpg.Pool,
    wakeup: WakeupBus | None,
    settings: Settings,
    *,
    host: str | None = None,
    port: int | None = None,
    interceptors: list[Any] | None = None,
) -> tuple[grpc.aio.Server, int]:
    """Create and bind the async gRPC Dispatcher server, returning `(server, bound_port)`."""
    server = grpc.aio.server(interceptors=interceptors) if interceptors else grpc.aio.server()
    servicer = DispatcherServicer(pool=pool, wakeup=wakeup, settings=settings)
    dispatcher_pb2_grpc.add_DispatcherServicer_to_server(  # type: ignore[no-untyped-call]
        servicer,
        server,
    )
    bind_host = host if host is not None else settings.grpc_host
    bind_port = port if port is not None else settings.grpc_port
    bound_port: int = server.add_insecure_port(f"{bind_host}:{bind_port}")
    if bound_port == 0:
        raise RuntimeError(f"Failed to bind gRPC server on {bind_host}:{bind_port}.")
    return server, bound_port


def create_grpc_server(
    pool: asyncpg.Pool,
    wakeup: WakeupBus | None,
    settings: Settings,
    *,
    interceptors: list[Any] | None = None,
) -> grpc.aio.Server:
    """Create and bind the async gRPC Dispatcher server."""
    server, _ = bind_grpc_server(pool, wakeup, settings, interceptors=interceptors)
    return server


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


async def serve(settings: Settings | None = None) -> None:
    """Run the gRPC dispatcher server until SIGINT or SIGTERM."""
    resolved_settings = settings if settings is not None else Settings()
    configure_logging(
        service="kiln-dispatch",
        json_logs=resolved_settings.log_json,
        level=resolved_settings.log_level,
    )
    if resolved_settings.metrics_enabled:
        start_metrics_http_server(resolved_settings.metrics_port_dispatch)
    tracer_provider = init_tracing(
        service_name=f"{resolved_settings.otel_service_name}-dispatch",
        enabled=resolved_settings.otel_enabled,
        otlp_endpoint=resolved_settings.otel_exporter_otlp_endpoint,
    )
    interceptors = create_grpc_server_interceptors(tracer_provider)

    pool = await create_pool(resolved_settings)
    wakeup = WakeupBus(
        resolved_settings.redis_url,
        poll_interval_s=resolved_settings.claim_poll_interval_s,
    )
    server = create_grpc_server(pool, wakeup, resolved_settings, interceptors=interceptors)

    stop_event = asyncio.Event()
    _install_signal_handlers(asyncio.get_running_loop(), stop_event)
    lag_task = asyncio.create_task(
        monitor_event_loop_lag(
            stop_event,
            interval_s=resolved_settings.event_loop_lag_interval_s,
        )
    )

    await server.start()
    _logger.info(
        "grpc_dispatcher_started",
        host=resolved_settings.grpc_host,
        port=resolved_settings.grpc_port,
    )
    try:
        await stop_event.wait()
    finally:
        _logger.info("grpc_dispatcher_stopping")
        stop_event.set()
        with contextlib.suppress(asyncio.CancelledError):
            await lag_task
        await server.stop(grace=5.0)
        await wakeup.close()
        await pool.close()
        shutdown_tracing(tracer_provider)


def main() -> None:
    """CLI entrypoint for `python -m kiln.dispatch.server`."""
    with contextlib.suppress(KeyboardInterrupt):
        asyncio.run(serve())


if __name__ == "__main__":
    main()
