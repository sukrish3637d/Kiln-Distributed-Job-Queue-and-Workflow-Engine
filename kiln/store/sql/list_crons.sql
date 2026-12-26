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
WHERE org_id = $1
  AND ($4::boolean IS NULL OR enabled = $4)
  AND (
      $2::timestamptz IS NULL
      OR (created_at, id) < ($2::timestamptz, $3::uuid)
  )
ORDER BY created_at DESC, id DESC
LIMIT $5;
