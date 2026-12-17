INSERT INTO job_attempts (id, org_id, job_id, attempt_no, worker_id, started_at)
VALUES ($1, $2, $3, $4, $5, now());
