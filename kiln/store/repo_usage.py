from __future__ import annotations

from datetime import date, datetime
from pathlib import Path
from uuid import UUID

import asyncpg
from pydantic import BaseModel, ConfigDict

_SQL_DIR = Path(__file__).resolve().parent / "sql"
_GET_ORG_POLICIES_SQL = (_SQL_DIR / "get_org_policies.sql").read_text(encoding="utf-8")
_UPDATE_ORG_POLICIES_SQL = (_SQL_DIR / "update_org_policies.sql").read_text(encoding="utf-8")
_COUNT_ACTIVE_JOBS_SQL = (_SQL_DIR / "count_active_jobs.sql").read_text(encoding="utf-8")
_COUNT_ORG_QUEUES_SQL = (_SQL_DIR / "count_org_queues.sql").read_text(encoding="utf-8")
_COUNT_ORG_CRONS_SQL = (_SQL_DIR / "count_org_crons.sql").read_text(encoding="utf-8")
_UPSERT_USAGE_DAILY_SQL = (_SQL_DIR / "upsert_usage_daily.sql").read_text(encoding="utf-8")
_GET_USAGE_TODAY_SQL = (_SQL_DIR / "get_usage_today.sql").read_text(encoding="utf-8")
_GET_USAGE_DAILY_RANGE_SQL = (_SQL_DIR / "get_usage_daily_range.sql").read_text(encoding="utf-8")


class OrgPolicies(BaseModel):
    """Per-organization rate-limit and quota policy settings."""

    model_config = ConfigDict(frozen=True)

    org_id: UUID
    name: str
    plan: str
    rate_limit_rps: float
    rate_limit_burst: int
    quota_max_daily_jobs: int
    quota_max_active_jobs: int
    quota_max_queues: int
    quota_max_crons: int
    created_at: datetime


class DailyUsageRecord(BaseModel):
    """Aggregated UTC calendar-day counters for an organization."""

    model_config = ConfigDict(frozen=True)

    org_id: UUID
    day: date
    jobs_enqueued: int
    jobs_succeeded: int
    jobs_failed: int
    jobs_dead: int
    jobs_cancelled: int
    api_requests: int
    rate_limited_requests: int
    updated_at: datetime


class UsageRepository:
    """Async repository for organization quotas, live counts, and daily usage rollups."""

    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool

    async def get_org_policies(self, org_id: UUID) -> OrgPolicies | None:
        """Fetch quota and rate-limit policy settings for `org_id`."""
        async with self._pool.acquire() as conn:
            row = await conn.fetchrow(_GET_ORG_POLICIES_SQL, org_id)
        if row is None:
            return None
        return OrgPolicies.model_validate(dict(row))

    async def update_org_policies(
        self,
        org_id: UUID,
        *,
        rate_limit_rps: float,
        rate_limit_burst: int,
        quota_max_daily_jobs: int,
        quota_max_active_jobs: int,
        quota_max_queues: int,
        quota_max_crons: int,
    ) -> OrgPolicies | None:
        """Update rate-limit and quota policies for `org_id`."""
        async with self._pool.acquire() as conn:
            row = await conn.fetchrow(
                _UPDATE_ORG_POLICIES_SQL,
                org_id,
                rate_limit_rps,
                rate_limit_burst,
                quota_max_daily_jobs,
                quota_max_active_jobs,
                quota_max_queues,
                quota_max_crons,
            )
        if row is None:
            return None
        return OrgPolicies.model_validate(dict(row))

    async def _fetch_count(
        self,
        sql: str,
        org_id: UUID,
        conn: asyncpg.Connection | None,
    ) -> int:
        if conn is not None:
            return int(await conn.fetchval(sql, org_id) or 0)
        async with self._pool.acquire() as pooled:
            return int(await pooled.fetchval(sql, org_id) or 0)

    async def count_active_jobs(
        self,
        org_id: UUID,
        *,
        conn: asyncpg.Connection | None = None,
    ) -> int:
        """Count active jobs (`scheduled`, `blocked`, `pending`, `running`) for `org_id`."""
        return await self._fetch_count(_COUNT_ACTIVE_JOBS_SQL, org_id, conn)

    async def count_org_queues(
        self,
        org_id: UUID,
        *,
        conn: asyncpg.Connection | None = None,
    ) -> int:
        """Count configured queues belonging to `org_id`."""
        return await self._fetch_count(_COUNT_ORG_QUEUES_SQL, org_id, conn)

    async def count_org_crons(
        self,
        org_id: UUID,
        *,
        conn: asyncpg.Connection | None = None,
    ) -> int:
        """Count scheduled cron jobs belonging to `org_id`."""
        return await self._fetch_count(_COUNT_ORG_CRONS_SQL, org_id, conn)

    async def increment_daily(
        self,
        org_id: UUID,
        *,
        jobs_enqueued: int = 0,
        jobs_succeeded: int = 0,
        jobs_failed: int = 0,
        jobs_dead: int = 0,
        jobs_cancelled: int = 0,
        api_requests: int = 0,
        rate_limited_requests: int = 0,
        conn: asyncpg.Connection | None = None,
    ) -> None:
        """Atomically increment UTC `usage_daily` counters for `org_id`."""
        if conn is not None:
            await increment_usage_daily(
                conn,
                org_id,
                jobs_enqueued=jobs_enqueued,
                jobs_succeeded=jobs_succeeded,
                jobs_failed=jobs_failed,
                jobs_dead=jobs_dead,
                jobs_cancelled=jobs_cancelled,
                api_requests=api_requests,
                rate_limited_requests=rate_limited_requests,
            )
            return
        async with self._pool.acquire() as pooled:
            await increment_usage_daily(
                pooled,
                org_id,
                jobs_enqueued=jobs_enqueued,
                jobs_succeeded=jobs_succeeded,
                jobs_failed=jobs_failed,
                jobs_dead=jobs_dead,
                jobs_cancelled=jobs_cancelled,
                api_requests=api_requests,
                rate_limited_requests=rate_limited_requests,
            )

    async def get_usage_today(self, org_id: UUID) -> DailyUsageRecord | None:
        """Fetch today's UTC usage counters for `org_id`."""
        async with self._pool.acquire() as conn:
            row = await conn.fetchrow(_GET_USAGE_TODAY_SQL, org_id)
        if row is None:
            return None
        return DailyUsageRecord.model_validate(dict(row))

    async def get_usage_range(
        self,
        org_id: UUID,
        start_day: date,
        end_day: date,
    ) -> list[DailyUsageRecord]:
        """Fetch daily usage counters for `org_id` across `[start_day, end_day]` inclusive."""
        async with self._pool.acquire() as conn:
            rows = await conn.fetch(_GET_USAGE_DAILY_RANGE_SQL, org_id, start_day, end_day)
        return [DailyUsageRecord.model_validate(dict(row)) for row in rows]


async def increment_usage_daily(
    conn: asyncpg.Connection,
    org_id: UUID,
    *,
    jobs_enqueued: int = 0,
    jobs_succeeded: int = 0,
    jobs_failed: int = 0,
    jobs_dead: int = 0,
    jobs_cancelled: int = 0,
    api_requests: int = 0,
    rate_limited_requests: int = 0,
) -> None:
    """Atomically increment UTC `usage_daily` counters inside an existing DB connection."""
    await conn.execute(
        _UPSERT_USAGE_DAILY_SQL,
        org_id,
        jobs_enqueued,
        jobs_succeeded,
        jobs_failed,
        jobs_dead,
        jobs_cancelled,
        api_requests,
        rate_limited_requests,
    )
