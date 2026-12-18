-- system-wide scheduler sweep (multi-org); returns org_id and pre-update attempt_id
WITH picked AS (
    SELECT
        id,
        org_id,
        current_attempt_id AS attempt_id,
        queue,
        attempts,
        max_attempts
    FROM jobs
    WHERE status = 'running'
      AND lease_expires_at < now()
    ORDER BY lease_expires_at, id
    LIMIT $1
    FOR UPDATE SKIP LOCKED
)
UPDATE jobs AS j
SET
    status = CASE
        WHEN j.attempts < j.max_attempts THEN 'scheduled'
        ELSE 'dead'
    END,
    run_at = CASE
        WHEN j.attempts < j.max_attempts THEN now()
        ELSE j.run_at
    END,
    last_error = 'lease expired',
    worker_id = NULL,
    current_attempt_id = NULL,
    lease_expires_at = NULL,
    finished_at = CASE
        WHEN j.attempts < j.max_attempts THEN NULL
        ELSE now()
    END,
    updated_at = now()
FROM picked AS p
WHERE j.id = p.id
  AND j.status = 'running'
  AND j.lease_expires_at < now()
RETURNING
    j.id,
    p.org_id,
    p.attempt_id,
    p.queue,
    j.status;
