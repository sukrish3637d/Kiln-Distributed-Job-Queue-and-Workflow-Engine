UPDATE jobs
SET
    cancel_requested = TRUE,
    status = CASE
        WHEN status IN ('scheduled', 'blocked', 'pending') THEN 'cancelled'
        ELSE status
    END,
    worker_id = CASE
        WHEN status IN ('scheduled', 'blocked', 'pending') THEN NULL
        ELSE worker_id
    END,
    current_attempt_id = CASE
        WHEN status IN ('scheduled', 'blocked', 'pending') THEN NULL
        ELSE current_attempt_id
    END,
    lease_expires_at = CASE
        WHEN status IN ('scheduled', 'blocked', 'pending') THEN NULL
        ELSE lease_expires_at
    END,
    finished_at = CASE
        WHEN status IN ('scheduled', 'blocked', 'pending') THEN now()
        ELSE finished_at
    END,
    updated_at = now()
WHERE org_id = $1
  AND workflow_id = $2
  AND status IN ('scheduled', 'blocked', 'pending', 'running')
RETURNING id, status;
