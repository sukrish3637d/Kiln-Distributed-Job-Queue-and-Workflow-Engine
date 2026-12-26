UPDATE dead_letters
SET discarded_at = now()
WHERE org_id = $1
  AND job_id = $2
  AND retried_at IS NULL
  AND discarded_at IS NULL
RETURNING job_id, org_id, queue, reason, dead_at, retried_at, discarded_at;
