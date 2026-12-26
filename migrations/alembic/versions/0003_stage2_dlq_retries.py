"""Stage 2 DLQ and retry configuration schema.

Revision ID: 0003_stage2
Revises: 0002_stage1
Create Date: 2026-12-26 10:55:00.000000

"""

from collections.abc import Sequence

from alembic import op

# revision identifiers, used by Alembic.
revision: str = "0003_stage2"
down_revision: str | Sequence[str] | None = "0002_stage1"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.execute(
        """
        CREATE TABLE dead_letters (
            job_id UUID PRIMARY KEY REFERENCES jobs(id) ON DELETE CASCADE,
            org_id UUID NOT NULL REFERENCES orgs(id) ON DELETE CASCADE,
            queue TEXT NOT NULL,
            reason TEXT NOT NULL,
            dead_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            retried_at TIMESTAMPTZ,
            discarded_at TIMESTAMPTZ
        )
        """
    )
    op.execute(
        """
        CREATE INDEX dead_letters_active_idx
        ON dead_letters (org_id, queue, dead_at DESC)
        WHERE retried_at IS NULL AND discarded_at IS NULL
        """
    )

    op.execute(
        """
        ALTER TABLE queues
        ADD COLUMN retry_base_s DOUBLE PRECISION NOT NULL DEFAULT 2.0
        CHECK (retry_base_s > 0)
        """
    )
    op.execute(
        """
        ALTER TABLE queues
        ADD COLUMN retry_cap_s DOUBLE PRECISION NOT NULL DEFAULT 600.0
        CHECK (retry_cap_s > 0)
        """
    )
    op.execute(
        """
        ALTER TABLE queues
        ADD CONSTRAINT queues_retry_cap_gte_base_chk
        CHECK (retry_cap_s >= retry_base_s)
        """
    )

    op.execute(
        """
        ALTER TABLE jobs
        ADD COLUMN retry_base_s DOUBLE PRECISION
        CHECK (retry_base_s IS NULL OR retry_base_s > 0)
        """
    )
    op.execute(
        """
        ALTER TABLE jobs
        ADD COLUMN retry_cap_s DOUBLE PRECISION
        CHECK (retry_cap_s IS NULL OR retry_cap_s > 0)
        """
    )
    op.execute(
        """
        ALTER TABLE jobs
        ADD CONSTRAINT jobs_retry_cap_gte_base_chk
        CHECK (retry_base_s IS NULL OR retry_cap_s IS NULL OR retry_cap_s >= retry_base_s)
        """
    )


def downgrade() -> None:
    op.execute("ALTER TABLE jobs DROP CONSTRAINT IF EXISTS jobs_retry_cap_gte_base_chk")
    op.execute("ALTER TABLE jobs DROP COLUMN IF EXISTS retry_cap_s")
    op.execute("ALTER TABLE jobs DROP COLUMN IF EXISTS retry_base_s")

    op.execute("ALTER TABLE queues DROP CONSTRAINT IF EXISTS queues_retry_cap_gte_base_chk")
    op.execute("ALTER TABLE queues DROP COLUMN IF EXISTS retry_cap_s")
    op.execute("ALTER TABLE queues DROP COLUMN IF EXISTS retry_base_s")

    op.execute("DROP TABLE IF EXISTS dead_letters")
