-- system-wide scheduler sweep (multi-org); returns org_id and pre-update attempt_id
WITH picked AS (
    SELECT
        id,
        org_id,
        current_attempt_id AS attempt_id,
        queue,
        attempts,
        max_attempts,
        retry_base_s AS job_base_s,
        retry_cap_s AS job_cap_s,
        workflow_id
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
LEFT JOIN queues AS q
  ON q.org_id = p.org_id
 AND q.name = p.queue
WHERE j.id = p.id
  AND j.status = 'running'
  AND j.lease_expires_at < now()
RETURNING
    j.id,
    p.org_id,
    p.attempt_id,
    p.queue,
    j.status,
    j.attempts,
    p.job_base_s,
    p.job_cap_s,
    q.retry_base_s AS queue_base_s,
    q.retry_cap_s AS queue_cap_s,
    p.workflow_id;
