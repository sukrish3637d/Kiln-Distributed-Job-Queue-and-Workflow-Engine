from datetime import datetime
from uuid import UUID

import asyncpg
from pydantic import BaseModel

from kiln.auth.hashing import hash_secret
from kiln.auth.keys import Role, generate_api_key, parse_api_key
from kiln.queue.state import new_uuid7

_INSERT_ORG_SQL = """
INSERT INTO orgs (id, name, plan)
VALUES ($1, $2, $3)
RETURNING id, name, plan, quota_jobs_per_day, quota_concurrent, created_at;
"""

_INSERT_API_KEY_SQL = """
INSERT INTO api_keys (id, org_id, prefix, key_hash, role)
VALUES ($1, $2, $3, $4, $5);
"""

_LOOKUP_API_KEY_SQL = """
SELECT id, org_id, prefix, key_hash, role, last_used_at, revoked_at, created_at
FROM api_keys
WHERE prefix = $1;
"""

_TOUCH_API_KEY_SQL = """
UPDATE api_keys
SET last_used_at = now()
WHERE org_id = $1 AND id = $2;
"""


class OrgRecord(BaseModel):
    """Database record for an organization."""

    id: UUID
    name: str
    plan: str
    quota_jobs_per_day: int
    quota_concurrent: int
    created_at: datetime


class ApiKeyLookup(BaseModel):
    """Database record returned when looking up an API key by prefix."""

    id: UUID
    org_id: UUID
    prefix: str
    key_hash: str
    role: Role
    last_used_at: datetime | None
    revoked_at: datetime | None
    created_at: datetime


class OrgRepository:
    """Async repository for organization and API key persistence."""

    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool

    async def create_org_with_admin_key(
        self,
        name: str,
        plan: str = "free",
    ) -> tuple[OrgRecord, str]:
        """Create an organization and an initial admin API key in one transaction."""
        org_id = new_uuid7()
        key_id = new_uuid7()
        raw_token = generate_api_key()
        parsed = parse_api_key(raw_token)
        if parsed is None:
            raise RuntimeError("Generated API key failed format validation.")
        prefix, secret = parsed
        key_hash = await hash_secret(secret)

        async with self._pool.acquire() as conn, conn.transaction():
            org_row = await conn.fetchrow(_INSERT_ORG_SQL, org_id, name, plan)
            if org_row is None:
                raise RuntimeError("Failed to insert organization row.")
            await conn.execute(
                _INSERT_API_KEY_SQL,
                key_id,
                org_id,
                prefix,
                key_hash,
                Role.ADMIN.value,
            )

        return OrgRecord.model_validate(dict(org_row)), raw_token

    async def lookup_api_key_by_prefix(self, prefix: str) -> ApiKeyLookup | None:
        """Fetch an API key record by its unique prefix."""
        async with self._pool.acquire() as conn:
            row = await conn.fetchrow(_LOOKUP_API_KEY_SQL, prefix)
        if row is None:
            return None
        return ApiKeyLookup.model_validate(dict(row))

    async def touch_api_key_last_used(self, org_id: UUID, key_id: UUID) -> None:
        """Update `last_used_at` for an authenticated API key."""
        async with self._pool.acquire() as conn:
            await conn.execute(_TOUCH_API_KEY_SQL, org_id, key_id)
