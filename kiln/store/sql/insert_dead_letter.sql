INSERT INTO dead_letters (job_id, org_id, queue, reason, dead_at, retried_at, discarded_at)
VALUES ($1, $2, $3, $4, now(), NULL, NULL)
ON CONFLICT (job_id) DO UPDATE
SET queue = EXCLUDED.queue,
    reason = EXCLUDED.reason,
    dead_at = now(),
    retried_at = NULL,
    discarded_at = NULL;
