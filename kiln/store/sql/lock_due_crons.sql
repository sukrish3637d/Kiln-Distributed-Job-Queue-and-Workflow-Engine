-- system-wide scheduler sweep (multi-org); locks due enabled cron rows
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
WHERE enabled = TRUE
  AND next_run_at <= now()
ORDER BY next_run_at, id
LIMIT $1
FOR UPDATE SKIP LOCKED;
