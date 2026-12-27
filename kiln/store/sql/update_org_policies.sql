UPDATE orgs
SET
    rate_limit_rps = $2,
    rate_limit_burst = $3,
    quota_max_daily_jobs = $4,
    quota_max_active_jobs = $5,
    quota_max_queues = $6,
    quota_max_crons = $7
WHERE id = $1
RETURNING
    id AS org_id,
    name,
    plan,
    rate_limit_rps,
    rate_limit_burst,
    quota_max_daily_jobs,
    quota_max_active_jobs,
    quota_max_queues,
    quota_max_crons,
    created_at;
