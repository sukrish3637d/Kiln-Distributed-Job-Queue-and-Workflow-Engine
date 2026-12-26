UPDATE workflow_steps
SET status = 'running'
WHERE org_id = $1
  AND job_id = $2
  AND status = 'pending';
