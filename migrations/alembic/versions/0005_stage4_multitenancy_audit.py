"""Stage 4 multi-tenancy quotas, daily usage metrics, and audit log schema.

Revision ID: 0005_stage4
Revises: 0004_stage3
Create Date: 2026-12-26 23:20:00.000000

"""

from collections.abc import Sequence

from alembic import op

# revision identifiers, used by Alembic.
revision: str = "0005_stage4"
down_revision: str | Sequence[str] | None = "0004_stage3"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.execute(
        """
        ALTER TABLE orgs
        ADD COLUMN rate_limit_rps DOUBLE PRECISION NOT NULL DEFAULT 100.0
        CHECK (rate_limit_rps > 0)
        """
    )
    op.execute(
        """
        ALTER TABLE orgs
        ADD COLUMN rate_limit_burst INTEGER NOT NULL DEFAULT 200
        CHECK (rate_limit_burst >= 1)
        """
    )
    op.execute(
        """
        ALTER TABLE orgs
        ADD COLUMN quota_max_daily_jobs BIGINT NOT NULL DEFAULT 100000
        CHECK (quota_max_daily_jobs >= 1)
        """
    )
    op.execute(
        """
        ALTER TABLE orgs
        ADD COLUMN quota_max_active_jobs INTEGER NOT NULL DEFAULT 50000
        CHECK (quota_max_active_jobs >= 1)
        """
    )
    op.execute(
        """
        ALTER TABLE orgs
        ADD COLUMN quota_max_queues INTEGER NOT NULL DEFAULT 100
        CHECK (quota_max_queues >= 1)
        """
    )
    op.execute(
        """
        ALTER TABLE orgs
        ADD COLUMN quota_max_crons INTEGER NOT NULL DEFAULT 100
        CHECK (quota_max_crons >= 1)
        """
    )

    op.execute(
        """
        CREATE TABLE usage_daily (
            org_id UUID NOT NULL REFERENCES orgs(id) ON DELETE CASCADE,
            day DATE NOT NULL,
            jobs_enqueued BIGINT NOT NULL DEFAULT 0 CHECK (jobs_enqueued >= 0),
            jobs_succeeded BIGINT NOT NULL DEFAULT 0 CHECK (jobs_succeeded >= 0),
            jobs_failed BIGINT NOT NULL DEFAULT 0 CHECK (jobs_failed >= 0),
            jobs_dead BIGINT NOT NULL DEFAULT 0 CHECK (jobs_dead >= 0),
            jobs_cancelled BIGINT NOT NULL DEFAULT 0 CHECK (jobs_cancelled >= 0),
            api_requests BIGINT NOT NULL DEFAULT 0 CHECK (api_requests >= 0),
            rate_limited_requests BIGINT NOT NULL DEFAULT 0 CHECK (rate_limited_requests >= 0),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            PRIMARY KEY (org_id, day)
        )
        """
    )

    op.execute(
        """
        CREATE TABLE audit_logs (
            id UUID PRIMARY KEY,
            org_id UUID NOT NULL REFERENCES orgs(id) ON DELETE CASCADE,
            actor_key_id UUID REFERENCES api_keys(id) ON DELETE SET NULL,
            actor_role TEXT NOT NULL,
            action TEXT NOT NULL,
            resource_type TEXT NOT NULL,
            resource_id TEXT,
            metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now()
        )
        """
    )
    op.execute(
        """
        CREATE INDEX audit_logs_org_created_idx
        ON audit_logs (org_id, created_at DESC, id DESC)
        """
    )
    op.execute(
        """
        CREATE INDEX audit_logs_org_action_idx
        ON audit_logs (org_id, action, created_at DESC)
        """
    )

    op.execute(
        """
        CREATE INDEX api_keys_org_created_idx
        ON api_keys (org_id, created_at DESC, id DESC)
        """
    )


def downgrade() -> None:
    op.execute("DROP INDEX IF EXISTS api_keys_org_created_idx")
    op.execute("DROP INDEX IF EXISTS audit_logs_org_action_idx")
    op.execute("DROP INDEX IF EXISTS audit_logs_org_created_idx")
    op.execute("DROP TABLE IF EXISTS audit_logs")
    op.execute("DROP TABLE IF EXISTS usage_daily")

    op.execute("ALTER TABLE orgs DROP COLUMN IF EXISTS quota_max_crons")
    op.execute("ALTER TABLE orgs DROP COLUMN IF EXISTS quota_max_queues")
    op.execute("ALTER TABLE orgs DROP COLUMN IF EXISTS quota_max_active_jobs")
    op.execute("ALTER TABLE orgs DROP COLUMN IF EXISTS quota_max_daily_jobs")
    op.execute("ALTER TABLE orgs DROP COLUMN IF EXISTS rate_limit_burst")
    op.execute("ALTER TABLE orgs DROP COLUMN IF EXISTS rate_limit_rps")
