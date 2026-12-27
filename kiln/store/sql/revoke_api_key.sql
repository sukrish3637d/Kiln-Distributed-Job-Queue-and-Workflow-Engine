UPDATE api_keys
SET revoked_at = now()
WHERE org_id = $1
  AND id = $2
  AND revoked_at IS NULL
RETURNING id, org_id, prefix, role, last_used_at, revoked_at, created_at;
