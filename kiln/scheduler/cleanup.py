from __future__ import annotations

from pathlib import Path

import asyncpg

_SQL_DIR = Path(__file__).resolve().parent.parent / "store" / "sql"
_CLEANUP_EXPIRED_IDEM_SQL = (
    _SQL_DIR / "cleanup_expired_idempotency_keys.sql"
).read_text(encoding="utf-8")


async def cleanup_expired_idempotency_keys(
    pool: asyncpg.Pool,
    *,
    retention_days: int,
    batch_size: int,
) -> int:
    """Null out expired terminal idempotency keys older than `retention_days`."""
    retention_secs = max(0, retention_days) * 86400
    async with pool.acquire() as conn:
        rows = await conn.fetch(_CLEANUP_EXPIRED_IDEM_SQL, retention_secs, batch_size)
    return len(rows)
