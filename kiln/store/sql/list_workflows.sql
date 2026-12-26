SELECT
    id,
    org_id,
    name,
    status,
    definition,
    total_steps,
    needs_advance,
    created_at,
    updated_at,
    finished_at
FROM workflows
WHERE org_id = $1
  AND ($2::text IS NULL OR status = $2)
  AND (
      $3::timestamptz IS NULL
      OR (created_at, id) < ($3::timestamptz, $4::uuid)
  )
ORDER BY created_at DESC, id DESC
LIMIT $5;
