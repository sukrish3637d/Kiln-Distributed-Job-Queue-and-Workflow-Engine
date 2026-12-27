SELECT id, org_id, prefix, role, last_used_at, revoked_at, created_at
FROM api_keys
WHERE org_id = $1
  AND ($2::boolean OR revoked_at IS NULL)
ORDER BY created_at DESC, id DESC
LIMIT $3;
