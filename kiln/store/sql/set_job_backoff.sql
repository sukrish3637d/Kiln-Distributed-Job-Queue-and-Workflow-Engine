UPDATE jobs
SET run_at = now() + make_interval(secs => $3),
    updated_at = now()
WHERE org_id = $1
  AND id = $2
  AND status = 'scheduled';
