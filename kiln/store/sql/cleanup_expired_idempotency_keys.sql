-- system-wide scheduler sweep (multi-org); nulls expired terminal idempotency keys
WITH picked AS (
    SELECT id
    FROM jobs
    WHERE idempotency_key IS NOT NULL
      AND status IN ('succeeded', 'dead', 'cancelled')
      AND finished_at < now() - make_interval(secs => $1)
    ORDER BY finished_at, id
    LIMIT $2
    FOR UPDATE SKIP LOCKED
)
UPDATE jobs AS j
SET
    idempotency_key = NULL,
    updated_at = now()
FROM picked AS p
WHERE j.id = p.id
RETURNING j.id;
