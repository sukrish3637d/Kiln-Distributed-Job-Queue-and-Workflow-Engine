SELECT
    id,
    org_id,
    name,
    status,
    definition,
    total_steps,
    needs_advance,
    created_at,
    updated_at,
    finished_at
FROM workflows
WHERE org_id = $1 AND id = $2;
