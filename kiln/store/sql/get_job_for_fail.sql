SELECT
    j.id,
    j.queue,
    j.attempts,
    j.max_attempts,
    j.retry_base_s AS job_base_s,
    j.retry_cap_s AS job_cap_s,
    q.retry_base_s AS queue_base_s,
    q.retry_cap_s AS queue_cap_s
FROM jobs AS j
LEFT JOIN queues AS q
  ON q.org_id = j.org_id
 AND q.name = j.queue
WHERE j.org_id = $1
  AND j.id = $2
  AND j.current_attempt_id = $3
  AND j.worker_id = $4
  AND j.status = 'running'
FOR UPDATE OF j;
