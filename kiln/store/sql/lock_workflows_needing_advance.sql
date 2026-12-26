-- system-wide scheduler sweep (multi-org); locks workflows needing async DAG advancement
SELECT
    id,
    org_id,
    status
FROM workflows
WHERE needs_advance = TRUE
ORDER BY updated_at, id
LIMIT $1
FOR UPDATE SKIP LOCKED;
