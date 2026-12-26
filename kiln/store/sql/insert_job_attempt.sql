INSERT INTO job_attempts (id, org_id, job_id, attempt_no, worker_id, started_at)
VALUES (
    $1,
    $2,
    $3,
    COALESCE(
        (
            SELECT MAX(attempt_no)
            FROM job_attempts
            WHERE org_id = $2 AND job_id = $3
        ),
        0
    ) + 1,
    $4,
    now()
);
