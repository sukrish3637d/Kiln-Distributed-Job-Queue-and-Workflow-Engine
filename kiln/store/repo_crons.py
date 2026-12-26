from __future__ import annotations

from datetime import UTC, datetime
from enum import Enum
from pathlib import Path
from typing import Any, Literal
from uuid import UUID

import asyncpg
from pydantic import BaseModel, ConfigDict

from kiln.queue.state import new_uuid7
from kiln.scheduler.cron_expr import next_run_after, parse_timezone, validate_cron_expr

_SQL_DIR = Path(__file__).resolve().parent / "sql"
_CREATE_CRON_SQL = (_SQL_DIR / "create_cron.sql").read_text(encoding="utf-8")
_GET_CRON_SQL = (_SQL_DIR / "get_cron.sql").read_text(encoding="utf-8")
_LIST_CRONS_SQL = (_SQL_DIR / "list_crons.sql").read_text(encoding="utf-8")
_UPDATE_CRON_SQL = (_SQL_DIR / "update_cron.sql").read_text(encoding="utf-8")
_DELETE_CRON_SQL = (_SQL_DIR / "delete_cron.sql").read_text(encoding="utf-8")


class _Unset(Enum):
    VALUE = 0


_UNSET = _Unset.VALUE
UNSET = _UNSET


class CronRecord(BaseModel):
    """Database record for a tenant cron schedule."""

    model_config = ConfigDict(frozen=True)

    id: UUID
    org_id: UUID
    name: str
    queue: str
    cron_expr: str
    timezone: str
    payload: dict[str, Any]
    priority: int
    max_attempts: int
    timeout_s: int
    retry_base_s: float | None = None
    retry_cap_s: float | None = None
    enabled: bool
    misfire_policy: Literal["fire_once", "skip"]
    next_run_at: datetime
    last_run_at: datetime | None = None
    created_at: datetime
    updated_at: datetime


def to_utc(dt: datetime) -> datetime:
    """Normalize a timezone-aware datetime to UTC."""
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError("Datetime must be timezone-aware")
    return dt.astimezone(UTC)


def _validate_retry_bounds(
    retry_base_s: float | None,
    retry_cap_s: float | None,
) -> tuple[float | None, float | None]:
    if retry_base_s is not None and retry_base_s <= 0:
        raise ValueError("retry_base_s must be > 0")
    if retry_cap_s is not None and retry_cap_s <= 0:
        raise ValueError("retry_cap_s must be > 0")
    if (
        retry_base_s is not None
        and retry_cap_s is not None
        and retry_cap_s < retry_base_s
    ):
        raise ValueError("retry_cap_s must be >= retry_base_s")
    return retry_base_s, retry_cap_s


class CronRepository:
    """Async repository for tenant-scoped cron schedule CRUD operations."""

    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool

    async def create_cron(
        self,
        *,
        org_id: UUID,
        name: str,
        queue: str,
        cron_expr: str,
        timezone: str = "UTC",
        payload: dict[str, Any] | None = None,
        priority: int = 5,
        max_attempts: int = 3,
        timeout_s: int = 300,
        retry_base_s: float | None = None,
        retry_cap_s: float | None = None,
        enabled: bool = True,
        misfire_policy: Literal["fire_once", "skip"] = "fire_once",
        next_run_at: datetime | None = None,
    ) -> CronRecord:
        """Create a new cron schedule scoped to `org_id`."""
        parse_timezone(timezone)
        validate_cron_expr(cron_expr)
        base_s, cap_s = _validate_retry_bounds(retry_base_s, retry_cap_s)
        resolved_next = (
            next_run_after(cron_expr, timezone, datetime.now(UTC))
            if next_run_at is None
            else to_utc(next_run_at)
        )
        cron_id = new_uuid7()
        body = payload if payload is not None else {}

        async with self._pool.acquire() as conn:
            row = await conn.fetchrow(
                _CREATE_CRON_SQL,
                cron_id,
                org_id,
                name,
                queue,
                cron_expr,
                timezone,
                body,
                priority,
                max_attempts,
                timeout_s,
                base_s,
                cap_s,
                enabled,
                misfire_policy,
                resolved_next,
            )
        if row is None:
            raise RuntimeError("create_cron returned no row.")
        return CronRecord.model_validate(dict(row))

    async def get_cron(self, org_id: UUID, cron_id: UUID) -> CronRecord | None:
        """Fetch a cron schedule by `(org_id, cron_id)`."""
        async with self._pool.acquire() as conn:
            row = await conn.fetchrow(_GET_CRON_SQL, org_id, cron_id)
        if row is None:
            return None
        return CronRecord.model_validate(dict(row))

    async def list_crons(
        self,
        *,
        org_id: UUID,
        enabled: bool | None = None,
        cursor_created_at: datetime | None = None,
        cursor_id: UUID | None = None,
        limit: int = 50,
    ) -> list[CronRecord]:
        """List cron schedules for `org_id` using keyset cursor pagination."""
        cursor_ts = to_utc(cursor_created_at) if cursor_created_at is not None else None
        async with self._pool.acquire() as conn:
            rows = await conn.fetch(
                _LIST_CRONS_SQL,
                org_id,
                cursor_ts,
                cursor_id,
                enabled,
                limit,
            )
        return [CronRecord.model_validate(dict(row)) for row in rows]

    async def update_cron(
        self,
        *,
        org_id: UUID,
        cron_id: UUID,
        name: str | _Unset = _UNSET,
        queue: str | _Unset = _UNSET,
        cron_expr: str | _Unset = _UNSET,
        timezone: str | _Unset = _UNSET,
        payload: dict[str, Any] | _Unset = _UNSET,
        priority: int | _Unset = _UNSET,
        max_attempts: int | _Unset = _UNSET,
        timeout_s: int | _Unset = _UNSET,
        retry_base_s: float | None | _Unset = _UNSET,
        retry_cap_s: float | None | _Unset = _UNSET,
        enabled: bool | _Unset = _UNSET,
        misfire_policy: Literal["fire_once", "skip"] | _Unset = _UNSET,
        next_run_at: datetime | _Unset = _UNSET,
    ) -> CronRecord | None:
        """Update mutable fields on a cron schedule scoped to `org_id`."""
        async with self._pool.acquire() as conn, conn.transaction():
            existing_row = await conn.fetchrow(_GET_CRON_SQL, org_id, cron_id)
            if existing_row is None:
                return None
            existing = CronRecord.model_validate(dict(existing_row))

            new_name = existing.name if isinstance(name, _Unset) else name
            new_queue = existing.queue if isinstance(queue, _Unset) else queue
            new_expr = existing.cron_expr if isinstance(cron_expr, _Unset) else cron_expr
            new_tz = existing.timezone if isinstance(timezone, _Unset) else timezone
            new_payload = existing.payload if isinstance(payload, _Unset) else payload
            new_priority = existing.priority if isinstance(priority, _Unset) else priority
            new_max_attempts = (
                existing.max_attempts if isinstance(max_attempts, _Unset) else max_attempts
            )
            new_timeout_s = existing.timeout_s if isinstance(timeout_s, _Unset) else timeout_s
            new_base_s = (
                existing.retry_base_s if isinstance(retry_base_s, _Unset) else retry_base_s
            )
            new_cap_s = existing.retry_cap_s if isinstance(retry_cap_s, _Unset) else retry_cap_s
            new_enabled = existing.enabled if isinstance(enabled, _Unset) else enabled
            new_policy = (
                existing.misfire_policy
                if isinstance(misfire_policy, _Unset)
                else misfire_policy
            )

            parse_timezone(new_tz)
            validate_cron_expr(new_expr)
            _validate_retry_bounds(new_base_s, new_cap_s)

            if isinstance(next_run_at, _Unset):
                if new_expr != existing.cron_expr or new_tz != existing.timezone:
                    new_next = next_run_after(new_expr, new_tz, datetime.now(UTC))
                else:
                    new_next = existing.next_run_at
            else:
                new_next = to_utc(next_run_at)

            updated_row = await conn.fetchrow(
                _UPDATE_CRON_SQL,
                org_id,
                cron_id,
                new_name,
                new_queue,
                new_expr,
                new_tz,
                new_payload,
                new_priority,
                new_max_attempts,
                new_timeout_s,
                new_base_s,
                new_cap_s,
                new_enabled,
                new_policy,
                new_next,
            )
        if updated_row is None:
            return None
        return CronRecord.model_validate(dict(updated_row))

    async def delete_cron(self, org_id: UUID, cron_id: UUID) -> bool:
        """Delete a cron schedule scoped to `org_id`. Returns `True` if deleted."""
        async with self._pool.acquire() as conn:
            row = await conn.fetchrow(_DELETE_CRON_SQL, org_id, cron_id)
        return row is not None
