UPDATE jobs
SET
    status = 'cancelled',
    cancel_requested = FALSE,
    finished_at = now(),
    updated_at = now()
WHERE org_id = $1
  AND id = $2
  AND status = 'blocked'
RETURNING id, queue, status;
