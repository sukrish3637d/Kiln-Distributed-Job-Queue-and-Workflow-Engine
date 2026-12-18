import asyncio
import contextlib
import signal

import asyncpg
import grpc
import structlog

from kiln.config import Settings
from kiln.dispatch.servicer import DispatcherServicer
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
) -> tuple[grpc.aio.Server, int]:
    """Create and bind the async gRPC Dispatcher server, returning `(server, bound_port)`."""
    server = grpc.aio.server()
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
) -> grpc.aio.Server:
    """Create and bind the async gRPC Dispatcher server."""
    server, _ = bind_grpc_server(pool, wakeup, settings)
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
    pool = await create_pool(resolved_settings)
    wakeup = WakeupBus(
        resolved_settings.redis_url,
        poll_interval_s=resolved_settings.claim_poll_interval_s,
    )
    server = create_grpc_server(pool, wakeup, resolved_settings)

    stop_event = asyncio.Event()
    _install_signal_handlers(asyncio.get_running_loop(), stop_event)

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
        await server.stop(grace=5.0)
        await wakeup.close()
        await pool.close()


def main() -> None:
    """CLI entrypoint for `python -m kiln.dispatch.server`."""
    with contextlib.suppress(KeyboardInterrupt):
        asyncio.run(serve())


if __name__ == "__main__":
    main()
