SELECT
    name,
    paused,
    max_concurrency,
    default_timeout_s,
    default_max_attempts,
    retry_base_s,
    retry_cap_s
FROM queues
WHERE org_id = $1
  AND name = ANY($2::text[])
ORDER BY name;
