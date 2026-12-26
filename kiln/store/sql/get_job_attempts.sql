SELECT
    id,
    org_id,
    job_id,
    attempt_no,
    worker_id,
    started_at,
    finished_at,
    outcome,
    error,
    duration_ms
FROM job_attempts
WHERE org_id = $1 AND job_id = $2
ORDER BY attempt_no ASC;
