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
  AND ($2::text IS NULL OR d.queue = $2)
  AND d.retried_at IS NULL
  AND d.discarded_at IS NULL
  AND (
      $3::timestamptz IS NULL
      OR (d.dead_at, d.job_id) < ($3::timestamptz, $4::uuid)
  )
ORDER BY d.dead_at DESC, d.job_id DESC
LIMIT $5;
