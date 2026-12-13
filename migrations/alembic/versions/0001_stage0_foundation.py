"""Stage 0 foundation schema: orgs, api_keys, queues, and jobs.

Revision ID: 0001_stage0
Revises:
Create Date: 2026-12-13 13:15:00.000000

"""

from collections.abc import Sequence

from alembic import op

# revision identifiers, used by Alembic.
revision: str = "0001_stage0"
down_revision: str | Sequence[str] | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.execute(
        """
        CREATE TABLE orgs (
            id UUID PRIMARY KEY,
            name TEXT UNIQUE NOT NULL,
            plan TEXT NOT NULL DEFAULT 'free',
            quota_jobs_per_day INT NOT NULL DEFAULT 100000 CHECK (quota_jobs_per_day > 0),
            quota_concurrent INT NOT NULL DEFAULT 100 CHECK (quota_concurrent > 0),
            created_at TIMESTAMPTZ NOT NULL DEFAULT now()
        )
        """
    )

    op.execute(
        """
        CREATE TABLE api_keys (
            id UUID PRIMARY KEY,
            org_id UUID NOT NULL REFERENCES orgs(id) ON DELETE CASCADE,
            prefix TEXT UNIQUE NOT NULL,
            key_hash TEXT NOT NULL,
            role TEXT NOT NULL CHECK (role IN ('admin', 'developer', 'viewer')),
            last_used_at TIMESTAMPTZ,
            revoked_at TIMESTAMPTZ,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now()
        )
        """
    )
    op.execute("CREATE INDEX api_keys_org_idx ON api_keys (org_id)")

    op.execute(
        """
        CREATE TABLE queues (
            id UUID PRIMARY KEY,
            org_id UUID NOT NULL REFERENCES orgs(id) ON DELETE CASCADE,
            name TEXT NOT NULL,
            max_concurrency INT NOT NULL DEFAULT 100 CHECK (max_concurrency > 0),
            rate_limit_per_sec INT NOT NULL DEFAULT 1000 CHECK (rate_limit_per_sec > 0),
            default_timeout_s INT NOT NULL DEFAULT 300 CHECK (default_timeout_s > 0),
            default_max_attempts SMALLINT NOT NULL DEFAULT 3 CHECK (default_max_attempts >= 1),
            paused BOOLEAN NOT NULL DEFAULT FALSE,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            UNIQUE (org_id, name)
        )
        """
    )

    op.execute(
        """
        CREATE TABLE jobs (
            id UUID PRIMARY KEY,
            org_id UUID NOT NULL REFERENCES orgs(id) ON DELETE CASCADE,
            queue TEXT NOT NULL,
            status TEXT NOT NULL CHECK (
                status IN (
                    'scheduled',
                    'pending',
                    'running',
                    'succeeded',
                    'dead',
                    'blocked',
                    'cancelled'
                )
            ),
            priority SMALLINT NOT NULL DEFAULT 5 CHECK (priority BETWEEN 0 AND 9),
            payload JSONB NOT NULL,
            payload_meta JSONB NOT NULL DEFAULT '{}'::jsonb,
            result JSONB,
            idempotency_key TEXT,
            run_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            max_attempts SMALLINT NOT NULL DEFAULT 3 CHECK (max_attempts >= 1),
            attempts SMALLINT NOT NULL DEFAULT 0 CHECK (attempts >= 0),
            timeout_s INT NOT NULL DEFAULT 300 CHECK (timeout_s >= 1),
            lease_expires_at TIMESTAMPTZ,
            worker_id UUID,
            current_attempt_id UUID,
            workflow_id UUID,
            step_key TEXT,
            cancel_requested BOOLEAN NOT NULL DEFAULT FALSE,
            last_error TEXT,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            finished_at TIMESTAMPTZ
        )
        """
    )

    op.execute(
        """
        CREATE INDEX jobs_claim_idx
        ON jobs (org_id, queue, priority DESC, run_at, id)
        WHERE status = 'pending'
        """
    )
    op.execute(
        """
        CREATE INDEX jobs_lease_idx
        ON jobs (lease_expires_at)
        WHERE status = 'running'
        """
    )
    op.execute(
        """
        CREATE INDEX jobs_scheduled_idx
        ON jobs (run_at)
        WHERE status = 'scheduled'
        """
    )
    op.execute(
        """
        CREATE UNIQUE INDEX jobs_idem_idx
        ON jobs (org_id, idempotency_key)
        WHERE idempotency_key IS NOT NULL
        """
    )
    op.execute(
        """
        CREATE INDEX jobs_list_idx
        ON jobs (org_id, queue, created_at DESC, id)
        """
    )
    op.execute(
        """
        CREATE INDEX jobs_running_queue_idx
        ON jobs (org_id, queue)
        WHERE status = 'running'
        """
    )


def downgrade() -> None:
    op.execute("DROP TABLE IF EXISTS jobs")
    op.execute("DROP TABLE IF EXISTS queues")
    op.execute("DROP TABLE IF EXISTS api_keys")
    op.execute("DROP TABLE IF EXISTS orgs")
