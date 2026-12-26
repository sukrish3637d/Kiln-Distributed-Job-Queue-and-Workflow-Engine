UPDATE workflow_steps
SET status = 'cancelled'
WHERE org_id = $1
  AND workflow_id = $2
  AND status IN ('blocked', 'pending');
