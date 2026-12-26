SELECT
    workflow_id,
    org_id,
    step_key,
    status,
    continue_on_failure
FROM workflow_steps
WHERE org_id = $1 AND job_id = $2;
