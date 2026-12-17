UPDATE workers
SET last_heartbeat_at = now()
WHERE org_id = $1 AND id = $2;
