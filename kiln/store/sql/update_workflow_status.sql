UPDATE workflows
SET
    status = $3,
    needs_advance = $4,
    finished_at = CASE
        WHEN $3::text IN ('succeeded', 'failed', 'cancelled') THEN now()
        ELSE NULL
    END,
    updated_at = now()
WHERE org_id = $1 AND id = $2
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
