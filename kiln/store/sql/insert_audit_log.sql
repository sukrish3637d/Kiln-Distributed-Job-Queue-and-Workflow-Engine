INSERT INTO audit_logs (
    id,
    org_id,
    actor_key_id,
    actor_role,
    action,
    resource_type,
    resource_id,
    metadata
)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8::jsonb)
RETURNING
    id,
    org_id,
    actor_key_id,
    actor_role,
    action,
    resource_type,
    resource_id,
    metadata,
    created_at;
