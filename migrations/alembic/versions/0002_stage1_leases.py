"""Stage 1 leases schema: job_attempts and workers.

Revision ID: 0002_stage1
Revises: 0001_stage0
Create Date: 2026-12-17 19:40:00.000000

"""

from collections.abc import Sequence

from alembic import op

# revision identifiers, used by Alembic.
revision: str = "0002_stage1"
down_revision: str | Sequence[str] | None = "0001_stage0"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.execute(
        """
        CREATE TABLE job_attempts (
            id UUID PRIMARY KEY,
            org_id UUID NOT NULL REFERENCES orgs(id) ON DELETE CASCADE,
            job_id UUID NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
            attempt_no SMALLINT NOT NULL CHECK (attempt_no >= 1),
            worker_id UUID NOT NULL,
            started_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            finished_at TIMESTAMPTZ,
            outcome TEXT CHECK (
                outcome IS NULL
                OR outcome IN ('succeeded', 'failed', 'retry', 'lease_expired', 'cancelled')
            ),
            error TEXT,
            duration_ms INTEGER CHECK (duration_ms IS NULL OR duration_ms >= 0),
            UNIQUE (job_id, attempt_no)
        )
        """
    )
    op.execute(
        """
        CREATE INDEX job_attempts_job_idx
        ON job_attempts (org_id, job_id, attempt_no)
        """
    )

    op.execute(
        """
        CREATE TABLE workers (
            id UUID PRIMARY KEY,
            org_id UUID NOT NULL REFERENCES orgs(id) ON DELETE CASCADE,
            hostname TEXT NOT NULL,
            pid INTEGER NOT NULL CHECK (pid > 0),
            queues TEXT[] NOT NULL,
            concurrency INTEGER NOT NULL CHECK (concurrency > 0),
            last_heartbeat_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            version TEXT NOT NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now()
        )
        """
    )
    op.execute(
        """
        CREATE INDEX workers_org_hb_idx
        ON workers (org_id, last_heartbeat_at DESC)
        """
    )


def downgrade() -> None:
    op.execute("DROP TABLE IF EXISTS workers")
    op.execute("DROP TABLE IF EXISTS job_attempts")
