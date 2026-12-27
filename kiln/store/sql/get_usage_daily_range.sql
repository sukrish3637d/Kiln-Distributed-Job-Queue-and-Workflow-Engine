SELECT
    org_id,
    day,
    jobs_enqueued,
    jobs_succeeded,
    jobs_failed,
    jobs_dead,
    jobs_cancelled,
    api_requests,
    rate_limited_requests,
    updated_at
FROM usage_daily
WHERE org_id = $1
  AND day >= $2
  AND day <= $3
ORDER BY day DESC;
