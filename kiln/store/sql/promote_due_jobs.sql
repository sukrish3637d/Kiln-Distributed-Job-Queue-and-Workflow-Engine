-- system-wide scheduler sweep (multi-org); returns org_id and queue for wake-ups
WITH picked AS (
    SELECT id
    FROM jobs
    WHERE status = 'scheduled'
      AND run_at <= now()
    ORDER BY run_at, id
    LIMIT $1
    FOR UPDATE SKIP LOCKED
)
UPDATE jobs AS j
SET
    status = 'pending',
    updated_at = now()
FROM picked AS p
WHERE j.id = p.id
  AND j.status = 'scheduled'
RETURNING
    j.id,
    j.org_id,
    j.queue,
    j.status;
