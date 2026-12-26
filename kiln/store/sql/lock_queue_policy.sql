SELECT name, paused, max_concurrency
FROM queues
WHERE org_id = $1
  AND name = $2
FOR UPDATE;
