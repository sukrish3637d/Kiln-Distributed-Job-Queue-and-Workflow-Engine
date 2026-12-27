SELECT count(*)::integer
FROM jobs
WHERE org_id = $1
  AND status IN ('scheduled', 'blocked', 'pending', 'running');
