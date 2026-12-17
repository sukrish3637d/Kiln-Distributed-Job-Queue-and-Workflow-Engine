SELECT status
FROM jobs
WHERE org_id = $1 AND id = $2;
