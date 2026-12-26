UPDATE dead_letters
SET retried_at = now()
WHERE org_id = $1 AND job_id = $2;
