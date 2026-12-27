UPDATE jobs
SET status = 'succeeded',
    result = $4::jsonb,
    lease_expires_at = NULL,
    finished_at = now(),
    updated_at = now()
WHERE org_id = $1
  AND id = $2
  AND current_attempt_id = $3
  AND worker_id = $5
  AND status = 'running'
RETURNING id, queue, status, workflow_id;
