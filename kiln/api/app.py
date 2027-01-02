import asyncio
import contextlib
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request, Response

from kiln.api.errors import ProblemDetailError, problem_detail_handler
from kiln.api.responses import OrjsonResponse
from kiln.api.routes import (
    api_keys,
    audit,
    crons,
    dlq,
    health,
    jobs,
    org,
    orgs,
    queues,
    workers,
    workflows,
)
from kiln.auth.cache import VerifiedKeyCache
from kiln.config import Settings
from kiln.observability.logging import bind_request_context, clear_context, configure_logging
from kiln.observability.metrics import (
    HTTP_REQUEST_DURATION_SECONDS,
    HTTP_REQUESTS_TOTAL,
    monitor_event_loop_lag,
)
from kiln.observability.tracing import (
    init_tracing,
    instrument_fastapi_app,
    shutdown_tracing,
)
from kiln.queue.ratelimit import RateLimitDecision, RateLimiter
from kiln.queue.state import new_uuid7
from kiln.queue.wakeup import WakeupBus
from kiln.store.pool import create_pool


def create_app(settings: Settings | None = None) -> FastAPI:
    """Create and configure the FastAPI application instance."""
    resolved_settings = settings if settings is not None else Settings()
    tracer_provider = init_tracing(
        service_name=f"{resolved_settings.otel_service_name}-api",
        enabled=resolved_settings.otel_enabled,
        otlp_endpoint=resolved_settings.otel_exporter_otlp_endpoint,
    )

    @asynccontextmanager
    async def lifespan(application: FastAPI) -> AsyncIterator[None]:
        configure_logging(
            service="kiln-api",
            json_logs=resolved_settings.log_json,
            level=resolved_settings.log_level,
        )
        pool = await create_pool(resolved_settings)
        wakeup = WakeupBus(
            resolved_settings.redis_url,
            poll_interval_s=resolved_settings.claim_poll_interval_s,
        )
        auth_cache = VerifiedKeyCache(
            ttl_s=resolved_settings.auth_cache_ttl_s,
            max_size=resolved_settings.auth_cache_max_size,
        )
        rate_limiter = RateLimiter(
            resolved_settings.redis_url,
            enabled=resolved_settings.rate_limit_enabled,
            local_fallback=resolved_settings.rate_limit_local_fallback,
        )
        await rate_limiter.start()

        lag_stop = asyncio.Event()
        lag_task = asyncio.create_task(
            monitor_event_loop_lag(
                lag_stop,
                interval_s=resolved_settings.event_loop_lag_interval_s,
            )
        )

        application.state.pool = pool
        application.state.wakeup = wakeup
        application.state.auth_cache = auth_cache
        application.state.rate_limiter = rate_limiter
        application.state.org_policy_cache = {}
        try:
            yield
        finally:
            lag_stop.set()
            with contextlib.suppress(asyncio.CancelledError):
                await lag_task
            await rate_limiter.close()
            await wakeup.close()
            await pool.close()
            shutdown_tracing(tracer_provider)

    application = FastAPI(
        title="Kiln",
        version="0.1.0",
        default_response_class=OrjsonResponse,
        lifespan=lifespan,
    )
    application.state.settings = resolved_settings
    application.state.pool = None
    application.state.wakeup = None
    application.state.auth_cache = None
    application.state.rate_limiter = None
    application.state.org_policy_cache = {}

    @application.middleware("http")
    async def observability_and_headers_middleware(
        request: Request,
        call_next: Callable[[Request], Awaitable[Response]],
    ) -> Response:
        raw_req_id = request.headers.get("X-Request-ID")
        request_id = (
            raw_req_id.strip()[:128]
            if raw_req_id is not None and raw_req_id.strip()
            else str(new_uuid7())
        )
        bind_request_context(request_id=request_id)
        start_t = time.monotonic()
        response: Response | None = None
        try:
            response = await call_next(request)
            response.headers["X-Request-ID"] = request_id
            decision = getattr(request.state, "rate_limit", None)
            if isinstance(decision, RateLimitDecision):
                response.headers["X-RateLimit-Limit"] = str(decision.limit)
                response.headers["X-RateLimit-Remaining"] = str(decision.remaining)
            return response
        finally:
            elapsed = max(0.0, time.monotonic() - start_t)
            route = request.scope.get("route")
            route_path = str(getattr(route, "path", "unmatched"))
            status_code = response.status_code if response is not None else 500
            HTTP_REQUESTS_TOTAL.labels(
                method=request.method,
                route=route_path,
                status_class=f"{status_code // 100}xx",
            ).inc()
            HTTP_REQUEST_DURATION_SECONDS.labels(
                method=request.method,
                route=route_path,
            ).observe(elapsed)
            clear_context()

    application.add_exception_handler(ProblemDetailError, problem_detail_handler)
    application.include_router(health.router)
    application.include_router(orgs.router)
    application.include_router(jobs.router)
    application.include_router(queues.router)
    application.include_router(dlq.router)
    application.include_router(workers.router)
    application.include_router(workflows.router)
    application.include_router(crons.router)
    application.include_router(api_keys.router)
    application.include_router(org.router)
    application.include_router(audit.router)
    instrument_fastapi_app(application, tracer_provider)
    return application


app = create_app()
