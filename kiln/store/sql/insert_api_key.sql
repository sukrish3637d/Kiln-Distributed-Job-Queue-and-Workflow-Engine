INSERT INTO api_keys (id, org_id, prefix, key_hash, role)
VALUES ($1, $2, $3, $4, $5)
RETURNING id, org_id, prefix, role, last_used_at, revoked_at, created_at;
