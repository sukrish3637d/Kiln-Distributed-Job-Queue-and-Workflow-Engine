SELECT
    count(*) FILTER (WHERE status = 'scheduled')::integer AS scheduled,
    count(*) FILTER (WHERE status = 'pending')::integer AS pending,
    count(*) FILTER (WHERE status = 'running')::integer AS running,
    count(*) FILTER (WHERE status = 'succeeded')::integer AS succeeded,
    count(*) FILTER (WHERE status = 'dead')::integer AS dead,
    count(*) FILTER (WHERE status = 'blocked')::integer AS blocked,
    count(*) FILTER (WHERE status = 'cancelled')::integer AS cancelled,
    EXTRACT(
        EPOCH FROM (now() - min(created_at) FILTER (WHERE status = 'pending'))
    )::double precision AS oldest_pending_age_s,
    (
        SELECT count(*)::integer
        FROM dead_letters
        WHERE org_id = $1
          AND queue = $2
          AND retried_at IS NULL
          AND discarded_at IS NULL
    ) AS dlq_depth
FROM jobs
WHERE org_id = $1
  AND queue = $2;
