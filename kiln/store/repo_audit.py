from __future__ import annotations

from datetime import datetime
from pathlib import Path
from typing import Any
from uuid import UUID

import asyncpg
from pydantic import BaseModel, ConfigDict

from kiln.queue.state import new_uuid7

_SQL_DIR = Path(__file__).resolve().parent / "sql"
_INSERT_AUDIT_LOG_SQL = (_SQL_DIR / "insert_audit_log.sql").read_text(encoding="utf-8")
_LIST_AUDIT_LOGS_SQL = (_SQL_DIR / "list_audit_logs.sql").read_text(encoding="utf-8")


class AuditLogRecord(BaseModel):
    """Database record for a tenant audit trail event."""

    model_config = ConfigDict(frozen=True)

    id: UUID
    org_id: UUID
    actor_key_id: UUID | None = None
    actor_role: str
    action: str
    resource_type: str
    resource_id: str | None = None
    metadata: dict[str, Any]
    created_at: datetime


class AuditRepository:
    """Async repository for immutable tenant-scoped audit log entries."""

    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool

    async def record(
        self,
        *,
        org_id: UUID,
        actor_key_id: UUID | None,
        actor_role: str,
        action: str,
        resource_type: str,
        resource_id: str | None = None,
        metadata: dict[str, Any] | None = None,
        conn: asyncpg.Connection | None = None,
    ) -> AuditLogRecord:
        """Persist an audit log row on the provided connection or a pooled connection."""
        audit_id = new_uuid7()
        meta = metadata if metadata is not None else {}

        if conn is not None:
            row = await conn.fetchrow(
                _INSERT_AUDIT_LOG_SQL,
                audit_id,
                org_id,
                actor_key_id,
                actor_role,
                action,
                resource_type,
                resource_id,
                meta,
            )
        else:
            async with self._pool.acquire() as pooled:
                row = await pooled.fetchrow(
                    _INSERT_AUDIT_LOG_SQL,
                    audit_id,
                    org_id,
                    actor_key_id,
                    actor_role,
                    action,
                    resource_type,
                    resource_id,
                    meta,
                )

        if row is None:
            raise RuntimeError("insert_audit_log returned no row.")
        return AuditLogRecord.model_validate(dict(row))

    async def list_logs(
        self,
        org_id: UUID,
        *,
        action: str | None = None,
        cursor: tuple[datetime, UUID] | None = None,
        limit: int = 50,
    ) -> list[AuditLogRecord]:
        """List audit log entries scoped to `org_id` with keyset cursor pagination."""
        cursor_ts = cursor[0] if cursor is not None else None
        cursor_id = cursor[1] if cursor is not None else None
        async with self._pool.acquire() as conn:
            rows = await conn.fetch(
                _LIST_AUDIT_LOGS_SQL,
                org_id,
                action,
                cursor_ts,
                cursor_id,
                limit,
            )
        return [AuditLogRecord.model_validate(dict(row)) for row in rows]
