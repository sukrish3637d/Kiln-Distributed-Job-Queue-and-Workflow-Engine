UPDATE cron_jobs
SET
    next_run_at = $3::timestamptz,
    last_run_at = COALESCE($4::timestamptz, last_run_at),
    updated_at = now()
WHERE org_id = $1 AND id = $2;
