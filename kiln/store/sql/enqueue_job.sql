INSERT INTO jobs (
    id,
    org_id,
    queue,
    status,
    priority,
    payload,
    payload_meta,
    idempotency_key,
    run_at,
    max_attempts,
    timeout_s,
    retry_base_s,
    retry_cap_s
)
VALUES (
    $1,
    $2,
    $3,
    CASE
        WHEN $7::timestamptz IS NOT NULL AND $7::timestamptz > now() THEN 'scheduled'
        ELSE 'pending'
    END,
    $4,
    $5::jsonb,
    $10::jsonb,
    $6,
    COALESCE($7::timestamptz, now()),
    $8,
    $9,
    $11::double precision,
    $12::double precision
)
ON CONFLICT (org_id, idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING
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
