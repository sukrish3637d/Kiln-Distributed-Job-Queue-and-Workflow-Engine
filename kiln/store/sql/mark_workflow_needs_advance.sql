UPDATE workflows
SET
    needs_advance = TRUE,
    updated_at = now()
WHERE org_id = $1
  AND id = $2
  AND status IN ('pending', 'running');
