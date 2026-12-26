SELECT count(*)::integer
FROM workflow_steps
WHERE org_id = $1
  AND workflow_id = $2
  AND depends_on @> ARRAY[$3::text];
