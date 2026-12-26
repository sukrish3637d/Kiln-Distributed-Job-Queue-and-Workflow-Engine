UPDATE queues
SET max_concurrency = COALESCE($3::integer, max_concurrency),
    rate_limit_per_sec = COALESCE($4::integer, rate_limit_per_sec),
    default_timeout_s = COALESCE($5::integer, default_timeout_s),
    default_max_attempts = COALESCE($6::smallint, default_max_attempts),
    paused = COALESCE($7::boolean, paused),
    retry_base_s = COALESCE($8::double precision, retry_base_s),
    retry_cap_s = COALESCE($9::double precision, retry_cap_s)
WHERE org_id = $1 AND name = $2
RETURNING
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
    created_at;
