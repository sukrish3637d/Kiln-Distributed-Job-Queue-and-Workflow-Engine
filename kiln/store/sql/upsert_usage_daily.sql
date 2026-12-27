INSERT INTO usage_daily (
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
)
VALUES (
    $1,
    (now() AT TIME ZONE 'UTC')::date,
    $2,
    $3,
    $4,
    $5,
    $6,
    $7,
    $8,
    now()
)
ON CONFLICT (org_id, day) DO UPDATE SET
    jobs_enqueued = usage_daily.jobs_enqueued + EXCLUDED.jobs_enqueued,
    jobs_succeeded = usage_daily.jobs_succeeded + EXCLUDED.jobs_succeeded,
    jobs_failed = usage_daily.jobs_failed + EXCLUDED.jobs_failed,
    jobs_dead = usage_daily.jobs_dead + EXCLUDED.jobs_dead,
    jobs_cancelled = usage_daily.jobs_cancelled + EXCLUDED.jobs_cancelled,
    api_requests = usage_daily.api_requests + EXCLUDED.api_requests,
    rate_limited_requests = usage_daily.rate_limited_requests + EXCLUDED.rate_limited_requests,
    updated_at = now();
