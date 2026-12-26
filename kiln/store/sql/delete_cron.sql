DELETE FROM cron_jobs
WHERE org_id = $1 AND id = $2
RETURNING id;
