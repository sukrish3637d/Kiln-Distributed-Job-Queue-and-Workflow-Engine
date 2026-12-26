INSERT INTO queues (
    id,
    org_id,
    name,
    max_concurrency,
    rate_limit_per_sec,
    default_timeout_s,
    default_max_attempts,
    paused,
    retry_base_s,
    retry_cap_s
)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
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
