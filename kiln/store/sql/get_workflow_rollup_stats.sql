SELECT
    count(*) FILTER (
        WHERE status NOT IN ('succeeded', 'failed', 'skipped', 'cancelled')
    )::integer AS remaining_count,
    COALESCE(
        bool_or(status = 'failed' AND NOT continue_on_failure),
        FALSE
    ) AS has_fatal_failure
FROM workflow_steps
WHERE org_id = $1
  AND workflow_id = $2;
