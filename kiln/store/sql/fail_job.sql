UPDATE jobs
SET status = CASE
        WHEN $4::boolean AND attempts < max_attempts THEN 'scheduled'
        ELSE 'dead'
    END,
    run_at = CASE
        WHEN $4::boolean AND attempts < max_attempts THEN now() + make_interval(secs => $7)
        ELSE run_at
    END,
    last_error = $5,
    worker_id = NULL,
    current_attempt_id = NULL,
    lease_expires_at = NULL,
    finished_at = CASE
        WHEN $4::boolean AND attempts < max_attempts THEN NULL
        ELSE now()
    END,
    updated_at = now()
WHERE org_id = $1
  AND id = $2
  AND current_attempt_id = $3
  AND worker_id = $6
  AND status = 'running'
RETURNING id, queue, status, workflow_id;
