SELECT
    id,
    org_id,
    status,
    needs_advance
FROM workflows
WHERE org_id = $1 AND id = $2
FOR UPDATE;
