INSERT INTO workflow_steps (
    workflow_id,
    org_id,
    step_key,
    job_id,
    queue,
    depends_on,
    continue_on_failure,
    condition,
    status
)
VALUES (
    $1,
    $2,
    $3,
    $4,
    $5,
    $6::text[],
    $7,
    $8::jsonb,
    $9
);
