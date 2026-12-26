from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.responses import ORJSONResponse

from kiln.api.errors import ProblemDetailError, problem_detail_handler
from kiln.api.routes import crons, dlq, health, jobs, orgs, queues, workers, workflows
from kiln.config import Settings
from kiln.queue.wakeup import WakeupBus
from kiln.store.pool import create_pool


def create_app(settings: Settings | None = None) -> FastAPI:
    """Create and configure the FastAPI application instance."""
    resolved_settings = settings if settings is not None else Settings()

    @asynccontextmanager
    async def lifespan(application: FastAPI) -> AsyncIterator[None]:
        application.state.settings = resolved_settings
        pool = await create_pool(resolved_settings)
        wakeup = WakeupBus(
            resolved_settings.redis_url,
            poll_interval_s=resolved_settings.claim_poll_interval_s,
        )
        application.state.pool = pool
        application.state.wakeup = wakeup
        try:
            yield
        finally:
            await wakeup.close()
            await pool.close()

    application = FastAPI(
        title="Kiln",
        version="0.1.0",
        default_response_class=ORJSONResponse,
        lifespan=lifespan,
    )
    application.state.settings = resolved_settings
    application.state.pool = None
    application.state.wakeup = None

    application.add_exception_handler(ProblemDetailError, problem_detail_handler)
    application.include_router(health.router)
    application.include_router(orgs.router)
    application.include_router(jobs.router)
    application.include_router(queues.router)
    application.include_router(dlq.router)
    application.include_router(workers.router)
    application.include_router(workflows.router)
    application.include_router(crons.router)
    return application


app = create_app()
