INSERT INTO workers (id, org_id, hostname, pid, queues, concurrency, last_heartbeat_at, version)
VALUES ($1, $2, $3, $4, $5, $6, now(), $7)
RETURNING id, org_id, last_heartbeat_at;
