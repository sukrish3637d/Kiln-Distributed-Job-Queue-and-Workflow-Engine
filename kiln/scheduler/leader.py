from __future__ import annotations

import contextlib
from pathlib import Path

import asyncpg
import structlog

_logger = structlog.get_logger(__name__)

_SQL_DIR = Path(__file__).resolve().parent.parent / "store" / "sql"
_TRY_ADVISORY_LOCK_SQL = (_SQL_DIR / "try_advisory_lock.sql").read_text(encoding="utf-8")
_RELEASE_ADVISORY_LOCK_SQL = (_SQL_DIR / "release_advisory_lock.sql").read_text(encoding="utf-8")


class LeaderElector:
    """Single-leader election via a dedicated PostgreSQL session advisory lock.

    PostgreSQL session advisory locks (`pg_try_advisory_lock`) require a direct
    connection or session-mode pooler; they must never be checked out from a
    transaction-mode pooler such as transaction-pooled PgBouncer.
    """

    def __init__(
        self,
        *,
        dsn: str,
        lock_key: str,
        retry_interval_s: float = 2.0,
        statement_cache_size: int = 0,
    ) -> None:
        self._dsn = dsn
        self._lock_key = lock_key
        self._retry_interval_s = retry_interval_s
        self._statement_cache_size = statement_cache_size
        self._conn: asyncpg.Connection | None = None
        self._is_leader = False

    @property
    def is_leader(self) -> bool:
        return self._is_leader

    async def _close_conn(self) -> None:
        conn = self._conn
        self._conn = None
        if conn is not None and not conn.is_closed():
            with contextlib.suppress(Exception):
                await conn.close()

    async def try_acquire(self) -> bool:
        """Attempt to acquire the session advisory lock on a dedicated connection."""
        if self._is_leader and self._conn is not None and not self._conn.is_closed():
            return True

        await self._close_conn()
        try:
            conn = await asyncpg.connect(
                self._dsn,
                statement_cache_size=self._statement_cache_size,
            )
            self._conn = conn
            acquired = bool(await conn.fetchval(_TRY_ADVISORY_LOCK_SQL, self._lock_key))
        except Exception as exc:
            _logger.warning(
                "scheduler_leader_acquire_error",
                lock_key=self._lock_key,
                error=str(exc),
            )
            await self._close_conn()
            self._is_leader = False
            return False

        if not acquired:
            await self._close_conn()
            self._is_leader = False
            return False

        self._is_leader = True
        _logger.info("scheduler_leader_acquired", lock_key=self._lock_key)
        return True

    async def check_alive(self) -> bool:
        """Verify the dedicated advisory-lock connection is still healthy."""
        if not self._is_leader or self._conn is None or self._conn.is_closed():
            self._is_leader = False
            await self._close_conn()
            return False

        try:
            await self._conn.fetchval("SELECT 1")
            return True
        except Exception as exc:
            _logger.warning(
                "scheduler_leader_connection_lost",
                lock_key=self._lock_key,
                error=str(exc),
            )
            self._is_leader = False
            await self._close_conn()
            return False

    async def release(self) -> None:
        """Best-effort unlock and close the dedicated advisory-lock connection."""
        if self._conn is not None and not self._conn.is_closed():
            with contextlib.suppress(Exception):
                await self._conn.fetchval(_RELEASE_ADVISORY_LOCK_SQL, self._lock_key)
        await self._close_conn()
        if self._is_leader:
            _logger.info("scheduler_leader_released", lock_key=self._lock_key)
        self._is_leader = False
