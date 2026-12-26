"""Stage 3 scheduling, workflows, and idempotency cleanup schema.

Revision ID: 0004_stage3
Revises: 0003_stage2
Create Date: 2026-12-26 15:25:00.000000

"""

from collections.abc import Sequence

from alembic import op

# revision identifiers, used by Alembic.
revision: str = "0004_stage3"
down_revision: str | Sequence[str] | None = "0003_stage2"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.execute(
        """
        CREATE TABLE workflows (
            id UUID PRIMARY KEY,
            org_id UUID NOT NULL REFERENCES orgs(id) ON DELETE CASCADE,
            name TEXT NOT NULL,
            status TEXT NOT NULL CHECK (
                status IN ('pending', 'running', 'succeeded', 'failed', 'cancelled')
            ),
            definition JSONB NOT NULL,
            total_steps INTEGER NOT NULL CHECK (total_steps >= 1 AND total_steps <= 5000),
            needs_advance BOOLEAN NOT NULL DEFAULT FALSE,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            finished_at TIMESTAMPTZ
        )
        """
    )
    op.execute(
        """
        CREATE INDEX workflows_org_created_idx
        ON workflows (org_id, created_at DESC, id DESC)
        """
    )
    op.execute(
        """
        CREATE INDEX workflows_advance_idx
        ON workflows (updated_at)
        WHERE needs_advance = TRUE
        """
    )

    op.execute(
        """
        CREATE TABLE workflow_steps (
            workflow_id UUID NOT NULL REFERENCES workflows(id) ON DELETE CASCADE,
            org_id UUID NOT NULL REFERENCES orgs(id) ON DELETE CASCADE,
            step_key TEXT NOT NULL,
            job_id UUID REFERENCES jobs(id) ON DELETE SET NULL,
            queue TEXT NOT NULL,
            depends_on TEXT[] NOT NULL DEFAULT '{}'::text[],
            continue_on_failure BOOLEAN NOT NULL DEFAULT FALSE,
            condition JSONB,
            status TEXT NOT NULL CHECK (
                status IN (
                    'blocked',
                    'pending',
                    'running',
                    'succeeded',
                    'failed',
                    'skipped',
                    'cancelled'
                )
            ),
            PRIMARY KEY (workflow_id, step_key)
        )
        """
    )
    op.execute(
        """
        CREATE INDEX steps_org_wf_idx
        ON workflow_steps (org_id, workflow_id)
        """
    )
    op.execute(
        """
        CREATE INDEX steps_job_idx
        ON workflow_steps (job_id)
        WHERE job_id IS NOT NULL
        """
    )
    op.execute(
        """
        CREATE INDEX steps_deps_gin_idx
        ON workflow_steps USING GIN (depends_on)
        """
    )

    op.execute(
        """
        ALTER TABLE jobs
        ADD CONSTRAINT jobs_workflow_fk
        FOREIGN KEY (workflow_id) REFERENCES workflows(id) ON DELETE CASCADE
        """
    )
    op.execute(
        """
        CREATE INDEX jobs_workflow_idx
        ON jobs (org_id, workflow_id)
        WHERE workflow_id IS NOT NULL
        """
    )
    op.execute(
        """
        CREATE INDEX jobs_idem_cleanup_idx
        ON jobs (finished_at, id)
        WHERE idempotency_key IS NOT NULL
          AND status IN ('succeeded', 'dead', 'cancelled')
        """
    )

    op.execute(
        """
        CREATE TABLE cron_jobs (
            id UUID PRIMARY KEY,
            org_id UUID NOT NULL REFERENCES orgs(id) ON DELETE CASCADE,
            name TEXT NOT NULL,
            queue TEXT NOT NULL,
            cron_expr TEXT NOT NULL,
            timezone TEXT NOT NULL DEFAULT 'UTC',
            payload JSONB NOT NULL DEFAULT '{}'::jsonb,
            priority SMALLINT NOT NULL DEFAULT 5 CHECK (priority >= 0 AND priority <= 9),
            max_attempts SMALLINT NOT NULL DEFAULT 3
                CHECK (max_attempts >= 1 AND max_attempts <= 50),
            timeout_s INTEGER NOT NULL DEFAULT 300 CHECK (timeout_s >= 1 AND timeout_s <= 86400),
            retry_base_s DOUBLE PRECISION CHECK (retry_base_s IS NULL OR retry_base_s > 0),
            retry_cap_s DOUBLE PRECISION CHECK (retry_cap_s IS NULL OR retry_cap_s > 0),
            CONSTRAINT cron_jobs_retry_cap_gte_base_chk
                CHECK (retry_base_s IS NULL OR retry_cap_s IS NULL OR retry_cap_s >= retry_base_s),
            enabled BOOLEAN NOT NULL DEFAULT TRUE,
            misfire_policy TEXT NOT NULL DEFAULT 'fire_once'
                CHECK (misfire_policy IN ('fire_once', 'skip')),
            next_run_at TIMESTAMPTZ NOT NULL,
            last_run_at TIMESTAMPTZ,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            UNIQUE (org_id, name)
        )
        """
    )
    op.execute(
        """
        CREATE INDEX cron_jobs_due_idx
        ON cron_jobs (next_run_at, id)
        WHERE enabled = TRUE
        """
    )
    op.execute(
        """
        CREATE INDEX cron_jobs_org_idx
        ON cron_jobs (org_id, created_at DESC, id DESC)
        """
    )


def downgrade() -> None:
    op.execute("DROP TABLE IF EXISTS cron_jobs")
    op.execute("DROP INDEX IF EXISTS jobs_idem_cleanup_idx")
    op.execute("DROP INDEX IF EXISTS jobs_workflow_idx")
    op.execute("ALTER TABLE jobs DROP CONSTRAINT IF EXISTS jobs_workflow_fk")
    op.execute("DROP TABLE IF EXISTS workflow_steps")
    op.execute("DROP TABLE IF EXISTS workflows")
