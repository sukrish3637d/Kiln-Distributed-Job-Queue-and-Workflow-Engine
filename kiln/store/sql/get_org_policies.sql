SELECT
    id AS org_id,
    name,
    plan,
    rate_limit_rps,
    rate_limit_burst,
    quota_max_daily_jobs,
    quota_max_active_jobs,
    quota_max_queues,
    quota_max_crons,
    created_at
FROM orgs
WHERE id = $1;
