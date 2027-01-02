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
  AND idempotency_key = ANY($2::text[]);
