SELECT count(*)::integer
FROM queues
WHERE org_id = $1;
