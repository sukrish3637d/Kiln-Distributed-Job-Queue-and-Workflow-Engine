SELECT
    d.job_id,
    d.org_id,
    d.queue,
    d.reason,
    d.dead_at,
    d.retried_at,
    d.discarded_at,
    j.attempts,
    j.max_attempts,
    j.last_error
FROM dead_letters AS d
JOIN jobs AS j
  ON j.org_id = d.org_id
 AND j.id = d.job_id
WHERE d.org_id = $1
  AND d.job_id = $2;
