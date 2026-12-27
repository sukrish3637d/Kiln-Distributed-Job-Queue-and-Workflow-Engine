UPDATE job_attempts
SET finished_at = now(),
    outcome = $4,
    error = $5,
    duration_ms = GREATEST(
        0,
        (EXTRACT(EPOCH FROM (now() - started_at)) * 1000)::integer
    )
WHERE org_id = $1
  AND id = $2
  AND job_id = $3
  AND finished_at IS NULL
RETURNING duration_ms;
