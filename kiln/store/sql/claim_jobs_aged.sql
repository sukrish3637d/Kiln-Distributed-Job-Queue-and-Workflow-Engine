WITH picked AS (
    SELECT
        id,
        row_number() OVER () AS rn
    FROM (
        SELECT id
        FROM jobs
        WHERE org_id = $1
          AND queue = ANY($2::text[])
          AND status = 'pending'
          AND run_at <= now()
        ORDER BY
            LEAST(
                9,
                priority + FLOOR(
                    GREATEST(0, EXTRACT(EPOCH FROM (now() - run_at)))
                    / ($7::double precision * 60.0)
                )::integer
            ) DESC,
            run_at,
            id
        LIMIT $3
        FOR UPDATE SKIP LOCKED
    ) AS candidate
),
attempts_list AS (
    SELECT
        attempt_id,
        ord AS rn
    FROM unnest($5::uuid[]) WITH ORDINALITY AS t(attempt_id, ord)
)
UPDATE jobs AS j
SET
    status = 'running',
    worker_id = $4,
    attempts = j.attempts + 1,
    current_attempt_id = a.attempt_id,
    lease_expires_at = now() + make_interval(secs => $6),
    updated_at = now()
FROM picked AS p
JOIN attempts_list AS a ON a.rn = p.rn
WHERE j.id = p.id
  AND j.org_id = $1
RETURNING
    j.id,
    j.org_id,
    j.queue,
    j.status,
    j.priority,
    j.payload,
    j.payload_meta,
    j.result,
    j.idempotency_key,
    j.run_at,
    j.max_attempts,
    j.attempts,
    j.timeout_s,
    j.lease_expires_at,
    j.worker_id,
    j.current_attempt_id,
    j.workflow_id,
    j.step_key,
    j.cancel_requested,
    j.last_error,
    j.retry_base_s,
    j.retry_cap_s,
    j.created_at,
    j.updated_at,
    j.finished_at;
