SELECT
    id,
    org_id,
    name,
    max_concurrency,
    rate_limit_per_sec,
    default_timeout_s,
    default_max_attempts,
    paused,
    retry_base_s,
    retry_cap_s,
    created_at
FROM queues
WHERE org_id = $1
ORDER BY name ASC;
