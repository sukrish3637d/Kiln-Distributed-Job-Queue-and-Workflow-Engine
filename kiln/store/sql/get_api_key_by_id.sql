SELECT id, org_id, prefix, role, last_used_at, revoked_at, created_at
FROM api_keys
WHERE org_id = $1 AND id = $2;
