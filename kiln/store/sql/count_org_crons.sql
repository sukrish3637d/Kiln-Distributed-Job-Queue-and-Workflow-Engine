SELECT count(*)::integer
FROM cron_jobs
WHERE org_id = $1;
