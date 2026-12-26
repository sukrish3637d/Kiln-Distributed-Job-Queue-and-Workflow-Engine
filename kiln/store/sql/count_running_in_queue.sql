SELECT count(*)::integer
FROM jobs
WHERE org_id = $1
  AND queue = $2
  AND status = 'running';
