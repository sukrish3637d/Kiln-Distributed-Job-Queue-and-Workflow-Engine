import asyncio
import logging
import os
from collections.abc import AsyncIterator, Iterator
from pathlib import Path

import httpx
import pytest
from alembic import command
from alembic.config import Config
from testcontainers.postgres import PostgresContainer

from kiln.api.app import create_app
from kiln.config import Settings

_REPO_ROOT = Path(__file__).resolve().parents[2]


class _SlowCallbackCapture(logging.Handler):
    def __init__(self) -> None:
        super().__init__(level=logging.WARNING)
        self.messages: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        message = record.getMessage()
        if "Executing " in message and " took " in message:
            self.messages.append(message)


@pytest.fixture(autouse=True)
async def enforce_nonblocking_event_loop() -> AsyncIterator[None]:
    """Fail any integration test if a callback blocks the asyncio event loop for >100 ms."""
    loop = asyncio.get_running_loop()
    previous_debug = loop.get_debug()
    previous_slow_duration = loop.slow_callback_duration
    asyncio_logger = logging.getLogger("asyncio")
    previous_level = asyncio_logger.level

    capture = _SlowCallbackCapture()
    asyncio_logger.addHandler(capture)
    if asyncio_logger.level == logging.NOTSET or asyncio_logger.level > logging.WARNING:
        asyncio_logger.setLevel(logging.WARNING)

    loop.set_debug(True)
    loop.slow_callback_duration = 0.1

    try:
        yield
    finally:
        asyncio_logger.removeHandler(capture)
        asyncio_logger.setLevel(previous_level)
        loop.slow_callback_duration = previous_slow_duration
        loop.set_debug(previous_debug)

    if capture.messages:
        pytest.fail(
            "Asyncio event loop blocked for >100 ms: " + "; ".join(capture.messages)
        )


@pytest.fixture(scope="session")
def postgres_url() -> Iterator[str]:
    """Start a session-scoped PostgreSQL 16 container and apply Alembic migrations."""
    with PostgresContainer("postgres:16-alpine", driver=None) as container:
        db_url = container.get_connection_url(driver=None)
        previous_url = os.environ.get("KILN_DATABASE_URL")
        os.environ["KILN_DATABASE_URL"] = db_url
        try:
            alembic_cfg = Config(str(_REPO_ROOT / "alembic.ini"))
            alembic_cfg.set_main_option(
                "script_location",
                str(_REPO_ROOT / "migrations" / "alembic"),
            )
            command.upgrade(alembic_cfg, "head")
        finally:
            if previous_url is None:
                os.environ.pop("KILN_DATABASE_URL", None)
            else:
                os.environ["KILN_DATABASE_URL"] = previous_url
        yield db_url


@pytest.fixture
async def client(postgres_url: str) -> AsyncIterator[httpx.AsyncClient]:
    """Create a FastAPI app and HTTPX AsyncClient backed by the test PostgreSQL instance."""
    settings = Settings(
        database_url=postgres_url,
        bootstrap_token="test-bootstrap-token",
        db_pool_min=1,
        db_pool_max=10,
    )
    app = create_app(settings)
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://testserver",
        ) as async_client,
    ):
        yield async_client
