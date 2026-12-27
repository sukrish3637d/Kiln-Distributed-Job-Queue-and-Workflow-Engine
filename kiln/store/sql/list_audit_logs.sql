SELECT
    id,
    org_id,
    actor_key_id,
    actor_role,
    action,
    resource_type,
    resource_id,
    metadata,
    created_at
FROM audit_logs
WHERE org_id = $1
  AND ($2::text IS NULL OR action = $2)
  AND (
      $3::timestamptz IS NULL
      OR (created_at, id) < ($3::timestamptz, $4::uuid)
  )
ORDER BY created_at DESC, id DESC
LIMIT $5;
