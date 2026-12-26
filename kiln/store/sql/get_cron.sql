SELECT
    id,
    org_id,
    name,
    queue,
    cron_expr,
    timezone,
    payload,
    priority,
    max_attempts,
    timeout_s,
    retry_base_s,
    retry_cap_s,
    enabled,
    misfire_policy,
    next_run_at,
    last_run_at,
    created_at,
    updated_at
FROM cron_jobs
WHERE org_id = $1 AND id = $2;
