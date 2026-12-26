UPDATE workflows
SET
    status = 'cancelled',
    needs_advance = FALSE,
    finished_at = now(),
    updated_at = now()
WHERE org_id = $1
  AND id = $2
  AND status IN ('pending', 'running')
RETURNING
    id,
    org_id,
    name,
    status,
    definition,
    total_steps,
    needs_advance,
    created_at,
    updated_at,
    finished_at;
