SELECT
    id,
    org_id,
    hostname,
    pid,
    queues,
    concurrency,
    last_heartbeat_at,
    version,
    created_at
FROM workers
WHERE org_id = $1
ORDER BY last_heartbeat_at DESC, id DESC
LIMIT $2;
