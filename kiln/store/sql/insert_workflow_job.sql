INSERT INTO jobs (
    id,
    org_id,
    queue,
    status,
    priority,
    payload,
    payload_meta,
    run_at,
    max_attempts,
    timeout_s,
    retry_base_s,
    retry_cap_s,
    workflow_id,
    step_key
)
VALUES (
    $1,
    $2,
    $3,
    $4,
    $5,
    $6::jsonb,
    '{}'::jsonb,
    now(),
    $7,
    $8,
    $9::double precision,
    $10::double precision,
    $11,
    $12
);
