UPDATE workflow_steps
SET status = $4
WHERE org_id = $1
  AND workflow_id = $2
  AND step_key = $3;
