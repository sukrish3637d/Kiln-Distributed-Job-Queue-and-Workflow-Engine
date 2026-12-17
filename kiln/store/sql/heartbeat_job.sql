UPDATE jobs
SET lease_expires_at = now() + make_interval(secs => $4),
    updated_at = now()
WHERE org_id = $1
  AND id = $2
  AND current_attempt_id = $3
  AND worker_id = $5
  AND status = 'running'
RETURNING lease_expires_at, cancel_requested;
