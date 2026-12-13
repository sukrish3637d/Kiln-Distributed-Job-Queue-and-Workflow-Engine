from typing import Any

import asyncpg
import orjson

from kiln.config import Settings


def _jsonb_encoder(value: Any) -> str:
    return orjson.dumps(value).decode("utf-8")


def _jsonb_decoder(value: str) -> Any:
    return orjson.loads(value)


async def _init_connection(conn: asyncpg.Connection) -> None:
    await conn.set_type_codec(
        "jsonb",
        encoder=_jsonb_encoder,
        decoder=_jsonb_decoder,
        schema="pg_catalog",
    )
    await conn.set_type_codec(
        "json",
        encoder=_jsonb_encoder,
        decoder=_jsonb_decoder,
        schema="pg_catalog",
    )


async def create_pool(settings: Settings) -> asyncpg.Pool:
    """Create the asyncpg connection pool with orjson JSON/JSONB codecs."""
    pool = await asyncpg.create_pool(
        dsn=settings.database_url,
        min_size=settings.db_pool_min,
        max_size=settings.db_pool_max,
        statement_cache_size=settings.db_statement_cache_size,
        init=_init_connection,
    )
    if pool is None:
        raise RuntimeError("asyncpg.create_pool returned None")
    return pool
