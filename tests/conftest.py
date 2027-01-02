import os
from collections.abc import AsyncIterator, Iterator
from dataclasses import dataclass
from pathlib import Path

import asyncpg
import pytest
from alembic import command
from alembic.config import Config
from testcontainers.community.postgres import PostgresContainer
from testcontainers.core.container import DockerContainer
from testcontainers.core.wait_strategies import LogMessageWaitStrategy

from kiln.config import Settings
from kiln.dispatch.server import bind_grpc_server
from kiln.store.pool import create_pool

_REPO_ROOT = Path(__file__).resolve().parent.parent


@dataclass(frozen=True, slots=True)
class GrpcEnv:
    """Live ephemeral gRPC dispatcher and asyncpg pool backed by PostgreSQL 16."""

    addr: str
    pool: asyncpg.Pool
    settings: Settings
    postgres_url: str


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


@pytest.fixture(scope="session")
def redis_url() -> Iterator[str]:
    """Start a session-scoped Redis 7 container for Lua rate-limit tests."""
    container = (
        DockerContainer("redis:7-alpine")
        .with_exposed_ports(6379)
        .waiting_for(LogMessageWaitStrategy("Ready to accept connections"))
    )
    with container:
        host = container.get_container_host_ip()
        port = container.get_exposed_port(6379)
        yield f"redis://{host}:{port}/0"


@pytest.fixture
async def grpc_env(postgres_url: str) -> AsyncIterator[GrpcEnv]:
    """Spin up an ephemeral gRPC Dispatcher bound on `127.0.0.1:0` with DB polling fallback."""
    settings = Settings(
        database_url=postgres_url,
        bootstrap_token="test-bootstrap-token",
        db_pool_min=1,
        db_pool_max=20,
        grpc_host="127.0.0.1",
        grpc_port=0,
        claim_poll_interval_s=0.1,
    )
    pool = await create_pool(settings)
    server, bound_port = bind_grpc_server(
        pool,
        None,
        settings,
        host="127.0.0.1",
        port=0,
    )
    await server.start()
    try:
        yield GrpcEnv(
            addr=f"127.0.0.1:{bound_port}",
            pool=pool,
            settings=settings,
            postgres_url=postgres_url,
        )
    finally:
        await server.stop(grace=1.0)
        await pool.close()
