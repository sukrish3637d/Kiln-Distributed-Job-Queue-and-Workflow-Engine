UPDATE jobs
SET
    status = 'pending',
    updated_at = now()
WHERE org_id = $1
  AND id = $2
  AND status = 'blocked'
RETURNING id, queue, status;
