UPDATE jobs
SET cancel_requested = TRUE,
    status = CASE
        WHEN status IN ('scheduled', 'blocked', 'pending') THEN 'cancelled'
        ELSE status
    END,
    finished_at = CASE
        WHEN status IN ('scheduled', 'blocked', 'pending') THEN now()
        ELSE finished_at
    END,
    worker_id = CASE
        WHEN status IN ('scheduled', 'blocked', 'pending') THEN NULL
        ELSE worker_id
    END,
    current_attempt_id = CASE
        WHEN status IN ('scheduled', 'blocked', 'pending') THEN NULL
        ELSE current_attempt_id
    END,
    lease_expires_at = CASE
        WHEN status IN ('scheduled', 'blocked', 'pending') THEN NULL
        ELSE lease_expires_at
    END,
    updated_at = now()
WHERE org_id = $1
  AND id = $2
  AND status IN ('scheduled', 'blocked', 'pending', 'running')
RETURNING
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
    finished_at;
