SELECT
    ws.step_key,
    ws.status,
    ws.job_id,
    ws.queue,
    ws.depends_on,
    ws.continue_on_failure,
    ws.condition,
    j.result,
    j.last_error
FROM workflow_steps AS ws
LEFT JOIN jobs AS j
  ON j.id = ws.job_id
 AND j.org_id = ws.org_id
WHERE ws.org_id = $1
  AND ws.workflow_id = $2
  AND ws.depends_on @> ARRAY[$3::text];
