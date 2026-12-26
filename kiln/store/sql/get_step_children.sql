SELECT
    workflow_id,
    org_id,
    step_key,
    job_id,
    queue,
    depends_on,
    continue_on_failure,
    condition,
    status
FROM workflow_steps
WHERE org_id = $1
  AND workflow_id = $2
  AND depends_on @> ARRAY[$3::text];
