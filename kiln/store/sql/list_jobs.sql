SELECT
    id,
    org_id,
    queue,
    status,
    priority,
    payload,
    payload_meta,
    result,
    idempotency_key,
    run_at,
    max_attempts,
    attempts,
    timeout_s,
    lease_expires_at,
    worker_id,
    current_attempt_id,
    workflow_id,
    step_key,
    cancel_requested,
    last_error,
    retry_base_s,
    retry_cap_s,
    created_at,
    updated_at,
    finished_at
FROM jobs
WHERE org_id = $1
  AND ($2::text IS NULL OR queue = $2)
  AND ($3::text IS NULL OR status = $3)
  AND ($4::timestamptz IS NULL OR created_at >= $4)
  AND ($5::timestamptz IS NULL OR created_at <= $5)
  AND (
      $6::timestamptz IS NULL
      OR (created_at, id) < ($6::timestamptz, $7::uuid)
  )
ORDER BY created_at DESC, id DESC
LIMIT $8;
