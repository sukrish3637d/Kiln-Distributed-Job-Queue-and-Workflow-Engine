UPDATE jobs
SET status = 'cancelled',
    cancel_requested = TRUE,
    worker_id = NULL,
    current_attempt_id = NULL,
    lease_expires_at = NULL,
    finished_at = now(),
    updated_at = now()
WHERE org_id = $1
  AND id = $2
  AND current_attempt_id = $3
  AND worker_id = $4
  AND status = 'running'
RETURNING id, queue, status, workflow_id;
