from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Literal
from uuid import UUID

import asyncpg
from pydantic import BaseModel, Field

from kiln.queue.retry import compute_backoff_s, resolve_retry_params
from kiln.queue.state import JobStatus, assert_transition, new_uuid7
from kiln.store.repo_usage import increment_usage_daily
from kiln.workflow.advance import on_workflow_job_terminal

_SQL_DIR = Path(__file__).resolve().parent / "sql"
_ENQUEUE_JOB_SQL = (_SQL_DIR / "enqueue_job.sql").read_text(encoding="utf-8")
_ENQUEUE_JOBS_BATCH_SQL = (_SQL_DIR / "enqueue_jobs_batch.sql").read_text(encoding="utf-8")
_GET_JOB_SQL = (_SQL_DIR / "get_job.sql").read_text(encoding="utf-8")
_GET_JOB_BY_IDEM_SQL = (_SQL_DIR / "get_job_by_idempotency_key.sql").read_text(encoding="utf-8")
_GET_JOBS_BY_IDEM_KEYS_SQL = (_SQL_DIR / "get_jobs_by_idempotency_keys.sql").read_text(
    encoding="utf-8"
)
_GET_JOB_ATTEMPTS_SQL = (_SQL_DIR / "get_job_attempts.sql").read_text(encoding="utf-8")
_LIST_JOBS_SQL = (_SQL_DIR / "list_jobs.sql").read_text(encoding="utf-8")
_CLAIM_JOBS_SQL = (_SQL_DIR / "claim_jobs.sql").read_text(encoding="utf-8")
_CLAIM_JOBS_AGED_SQL = (_SQL_DIR / "claim_jobs_aged.sql").read_text(encoding="utf-8")
_MARK_WORKFLOW_STEP_RUNNING_SQL = (_SQL_DIR / "mark_workflow_step_running.sql").read_text(
    encoding="utf-8"
)
_INSERT_JOB_ATTEMPT_SQL = (_SQL_DIR / "insert_job_attempt.sql").read_text(encoding="utf-8")
_HEARTBEAT_JOB_SQL = (_SQL_DIR / "heartbeat_job.sql").read_text(encoding="utf-8")
_COMPLETE_JOB_SQL = (_SQL_DIR / "complete_job.sql").read_text(encoding="utf-8")
_GET_JOB_FOR_FAIL_SQL = (_SQL_DIR / "get_job_for_fail.sql").read_text(encoding="utf-8")
_FAIL_JOB_SQL = (_SQL_DIR / "fail_job.sql").read_text(encoding="utf-8")
_CLOSE_JOB_ATTEMPT_SQL = (_SQL_DIR / "close_job_attempt.sql").read_text(encoding="utf-8")
_GET_JOB_STATUS_SQL = (_SQL_DIR / "get_job_status.sql").read_text(encoding="utf-8")
_INSERT_DEAD_LETTER_SQL = (_SQL_DIR / "insert_dead_letter.sql").read_text(encoding="utf-8")
_LIST_DEAD_LETTERS_SQL = (_SQL_DIR / "list_dead_letters.sql").read_text(encoding="utf-8")
_GET_DEAD_LETTER_SQL = (_SQL_DIR / "get_dead_letter.sql").read_text(encoding="utf-8")
_RETRY_DEAD_JOB_SQL = (_SQL_DIR / "retry_dead_job.sql").read_text(encoding="utf-8")
_MARK_DEAD_LETTER_RETRIED_SQL = (_SQL_DIR / "mark_dead_letter_retried.sql").read_text(
    encoding="utf-8"
)
_DISCARD_DEAD_LETTER_SQL = (_SQL_DIR / "discard_dead_letter.sql").read_text(encoding="utf-8")
_CANCEL_JOB_SQL = (_SQL_DIR / "cancel_job.sql").read_text(encoding="utf-8")
_ACK_CANCEL_JOB_SQL = (_SQL_DIR / "ack_cancel_job.sql").read_text(encoding="utf-8")
_GET_QUEUE_POLICIES_SQL = (_SQL_DIR / "get_queue_policies.sql").read_text(encoding="utf-8")
_LOCK_QUEUE_POLICY_SQL = (_SQL_DIR / "lock_queue_policy.sql").read_text(encoding="utf-8")
_COUNT_RUNNING_IN_QUEUE_SQL = (_SQL_DIR / "count_running_in_queue.sql").read_text(encoding="utf-8")


class JobRecord(BaseModel):
    """Database record for a job row."""

    id: UUID
    org_id: UUID
    queue: str
    status: JobStatus
    priority: int
    payload: dict[str, Any]
    payload_meta: dict[str, Any]
    result: Any = None
    idempotency_key: str | None = None
    run_at: datetime
    max_attempts: int
    attempts: int
    timeout_s: int
    lease_expires_at: datetime | None = None
    worker_id: UUID | None = None
    current_attempt_id: UUID | None = None
    workflow_id: UUID | None = None
    step_key: str | None = None
    cancel_requested: bool
    last_error: str | None = None
    retry_base_s: float | None = None
    retry_cap_s: float | None = None
    created_at: datetime
    updated_at: datetime
    finished_at: datetime | None = None


class EnqueueResult(BaseModel):
    """Result of an idempotent enqueue operation."""

    job: JobRecord
    replayed: bool


class JobAttemptRecord(BaseModel):
    """Database record for an execution attempt row."""

    id: UUID
    org_id: UUID
    job_id: UUID
    attempt_no: int
    worker_id: UUID
    started_at: datetime
    finished_at: datetime | None = None
    outcome: str | None = None
    error: str | None = None
    duration_ms: int | None = None


class DeadLetterRecord(BaseModel):
    """Database record for a dead-letter entry, optionally joined with job metadata."""

    job_id: UUID
    org_id: UUID
    queue: str
    reason: str
    dead_at: datetime
    retried_at: datetime | None = None
    discarded_at: datetime | None = None
    attempts: int | None = None
    max_attempts: int | None = None
    last_error: str | None = None


class CancelJobResult(BaseModel):
    """Outcome of a cancel request against a job."""

    job: JobRecord | None = None
    outcome: Literal[
        "cancelled",
        "cancel_requested",
        "not_found",
        "already_cancelled",
        "not_cancellable",
    ]


class HeartbeatResult(BaseModel):
    """Outcome of a fenced lease-extension heartbeat."""

    accepted: bool
    stale: bool
    cancel_requested: bool = False
    lease_expires_at: datetime | None = None
    status: JobStatus | None = None
    reason: str = ""


class AckResult(BaseModel):
    """Outcome of a fenced job completion, failure, or cancel acknowledgement."""

    accepted: bool
    stale: bool
    status: str = ""
    reason: str = ""
    queue: str | None = None
    duration_s: float | None = None
    wake_targets: list[tuple[UUID, str]] = Field(default_factory=list)


@dataclass(frozen=True, slots=True)
class BatchJobItem:
    """Input descriptor for a single item inside `enqueue_jobs_batch()`."""

    queue: str
    payload: dict[str, Any]
    priority: int = 5
    idempotency_key: str | None = None
    run_at: datetime | None = None
    max_attempts: int = 3
    timeout_s: int = 300
    payload_meta: dict[str, Any] | None = None
    retry_base_s: float | None = None
    retry_cap_s: float | None = None


class JobRepository:
    """Async repository for tenant-scoped job, attempt, cancel, and DLQ operations."""

    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool

    async def enqueue_job_with_replay(
        self,
        *,
        org_id: UUID,
        queue: str,
        payload: dict[str, Any],
        priority: int = 5,
        idempotency_key: str | None = None,
        run_at: datetime | None = None,
        max_attempts: int = 3,
        timeout_s: int = 300,
        payload_meta: dict[str, Any] | None = None,
        retry_base_s: float | None = None,
        retry_cap_s: float | None = None,
    ) -> EnqueueResult:
        """Insert a job or return the existing row on idempotency-key conflict."""
        job_id = new_uuid7()
        meta = payload_meta if payload_meta is not None else {}
        async with self._pool.acquire() as conn:
            row = await conn.fetchrow(
                _ENQUEUE_JOB_SQL,
                job_id,
                org_id,
                queue,
                priority,
                payload,
                idempotency_key,
                run_at,
                max_attempts,
                timeout_s,
                meta,
                retry_base_s,
                retry_cap_s,
            )
            if row is not None:
                return EnqueueResult(
                    job=JobRecord.model_validate(dict(row)),
                    replayed=False,
                )

            if idempotency_key is None:
                raise RuntimeError("enqueue_job returned no row without idempotency_key.")

            existing_row = await conn.fetchrow(_GET_JOB_BY_IDEM_SQL, org_id, idempotency_key)
        if existing_row is None:
            raise RuntimeError("Conflicting job could not be retrieved by idempotency_key.")
        return EnqueueResult(
            job=JobRecord.model_validate(dict(existing_row)),
            replayed=True,
        )

    async def enqueue_job(
        self,
        *,
        org_id: UUID,
        queue: str,
        payload: dict[str, Any],
        priority: int = 5,
        idempotency_key: str | None = None,
        run_at: datetime | None = None,
        max_attempts: int = 3,
        timeout_s: int = 300,
        payload_meta: dict[str, Any] | None = None,
        retry_base_s: float | None = None,
        retry_cap_s: float | None = None,
    ) -> JobRecord:
        """Insert a new job row, raising `UniqueViolationError` on duplicate idempotency_key."""
        result = await self.enqueue_job_with_replay(
            org_id=org_id,
            queue=queue,
            payload=payload,
            priority=priority,
            idempotency_key=idempotency_key,
            run_at=run_at,
            max_attempts=max_attempts,
            timeout_s=timeout_s,
            payload_meta=payload_meta,
            retry_base_s=retry_base_s,
            retry_cap_s=retry_cap_s,
        )
        if result.replayed:
            raise asyncpg.UniqueViolationError(
                "A job with the given idempotency_key already exists."
            )
        return result.job

    async def get_jobs_by_idempotency_keys(
        self,
        org_id: UUID,
        idempotency_keys: list[str],
        *,
        conn: asyncpg.Connection | None = None,
    ) -> dict[str, JobRecord]:
        """Fetch existing jobs matching any key in `idempotency_keys`, keyed by key."""
        unique_keys = list(dict.fromkeys(idempotency_keys))
        if not unique_keys:
            return {}
        if conn is not None:
            rows = await conn.fetch(_GET_JOBS_BY_IDEM_KEYS_SQL, org_id, unique_keys)
        else:
            async with self._pool.acquire() as pooled:
                rows = await pooled.fetch(_GET_JOBS_BY_IDEM_KEYS_SQL, org_id, unique_keys)
        out: dict[str, JobRecord] = {}
        for row in rows:
            job = JobRecord.model_validate(dict(row))
            if job.idempotency_key is not None:
                out[job.idempotency_key] = job
        return out

    async def enqueue_jobs_batch(
        self,
        *,
        org_id: UUID,
        items: list[BatchJobItem],
        conn: asyncpg.Connection | None = None,
    ) -> list[EnqueueResult]:
        """Bulk-enqueue jobs in a single unnest round trip preserving input order."""
        if not items:
            return []

        async def _run(active_conn: asyncpg.Connection) -> list[EnqueueResult]:
            unique_keys = list(
                dict.fromkeys(
                    item.idempotency_key for item in items if item.idempotency_key is not None
                )
            )
            existing_by_key = await self.get_jobs_by_idempotency_keys(
                org_id,
                unique_keys,
                conn=active_conn,
            )

            results: list[EnqueueResult | None] = [None] * len(items)
            seen_new_keys: dict[str, int] = {}
            dup_source_index: dict[int, int] = {}
            insert_indices: list[int] = []

            for idx, item in enumerate(items):
                key = item.idempotency_key
                if key is not None:
                    existing_job = existing_by_key.get(key)
                    if existing_job is not None:
                        results[idx] = EnqueueResult(job=existing_job, replayed=True)
                    elif key in seen_new_keys:
                        dup_source_index[idx] = seen_new_keys[key]
                    else:
                        seen_new_keys[key] = idx
                        insert_indices.append(idx)
                else:
                    insert_indices.append(idx)

            if insert_indices:
                ids = [new_uuid7() for _ in insert_indices]
                queues = [items[i].queue for i in insert_indices]
                payloads = [items[i].payload for i in insert_indices]
                metas = [
                    items[i].payload_meta if items[i].payload_meta is not None else {}
                    for i in insert_indices
                ]
                statuses = [JobStatus.PENDING.value for _ in insert_indices]
                priorities = [items[i].priority for i in insert_indices]
                idem_keys = [items[i].idempotency_key for i in insert_indices]
                run_ats = [items[i].run_at for i in insert_indices]
                max_attempts_list = [items[i].max_attempts for i in insert_indices]
                timeout_s_list = [items[i].timeout_s for i in insert_indices]
                retry_base_list = [items[i].retry_base_s for i in insert_indices]
                retry_cap_list = [items[i].retry_cap_s for i in insert_indices]

                inserted_rows = await active_conn.fetch(
                    _ENQUEUE_JOBS_BATCH_SQL,
                    org_id,
                    ids,
                    queues,
                    payloads,
                    metas,
                    statuses,
                    priorities,
                    idem_keys,
                    run_ats,
                    max_attempts_list,
                    timeout_s_list,
                    retry_base_list,
                    retry_cap_list,
                )
                inserted_by_id = {
                    row["id"]: JobRecord.model_validate(dict(row)) for row in inserted_rows
                }

                missing_indices: list[int] = []
                for idx, job_id in zip(insert_indices, ids, strict=True):
                    inserted_job = inserted_by_id.get(job_id)
                    if inserted_job is not None:
                        results[idx] = EnqueueResult(job=inserted_job, replayed=False)
                    else:
                        missing_indices.append(idx)

                if missing_indices:
                    missing_keys = [
                        key
                        for idx in missing_indices
                        if (key := items[idx].idempotency_key) is not None
                    ]
                    if not missing_keys:
                        raise RuntimeError("enqueue_jobs_batch missed rows without idempotency.")
                    race_winners = await self.get_jobs_by_idempotency_keys(
                        org_id,
                        missing_keys,
                        conn=active_conn,
                    )
                    for idx in missing_indices:
                        mkey = items[idx].idempotency_key
                        winner = race_winners.get(mkey) if mkey is not None else None
                        if winner is None:
                            raise RuntimeError(
                                "Conflicting batch job could not be retrieved by idempotency_key."
                            )
                        results[idx] = EnqueueResult(job=winner, replayed=True)

            for idx, src_idx in dup_source_index.items():
                src_res = results[src_idx]
                if src_res is None:
                    raise RuntimeError("Duplicate batch key source entry was not resolved.")
                results[idx] = EnqueueResult(job=src_res.job, replayed=True)

            final_results: list[EnqueueResult] = []
            for res in results:
                if res is None:
                    raise RuntimeError("Batch enqueue produced an unresolved item.")
                final_results.append(res)
            return final_results

        if conn is not None:
            return await _run(conn)
        async with self._pool.acquire() as pooled, pooled.transaction():
            return await _run(pooled)

    async def get_job(self, org_id: UUID, job_id: UUID) -> JobRecord | None:
        """Fetch a single job scoped to `org_id`."""
        async with self._pool.acquire() as conn:
            row = await conn.fetchrow(_GET_JOB_SQL, org_id, job_id)
        if row is None:
            return None
        return JobRecord.model_validate(dict(row))

    async def get_job_by_idempotency_key(
        self,
        org_id: UUID,
        idempotency_key: str,
    ) -> JobRecord | None:
        """Fetch a single job scoped to `(org_id, idempotency_key)`."""
        async with self._pool.acquire() as conn:
            row = await conn.fetchrow(_GET_JOB_BY_IDEM_SQL, org_id, idempotency_key)
        if row is None:
            return None
        return JobRecord.model_validate(dict(row))

    async def get_job_attempts(self, org_id: UUID, job_id: UUID) -> list[JobAttemptRecord]:
        """Return all attempt rows for a job ordered by `attempt_no` ascending."""
        async with self._pool.acquire() as conn:
            rows = await conn.fetch(_GET_JOB_ATTEMPTS_SQL, org_id, job_id)
        return [JobAttemptRecord.model_validate(dict(row)) for row in rows]

    async def list_jobs(
        self,
        *,
        org_id: UUID,
        queue: str | None = None,
        status: JobStatus | None = None,
        created_after: datetime | None = None,
        created_before: datetime | None = None,
        cursor_created_at: datetime | None = None,
        cursor_id: UUID | None = None,
        limit: int = 50,
    ) -> list[JobRecord]:
        """List jobs scoped to `org_id` with optional filters and keyset pagination."""
        status_value = status.value if status is not None else None
        async with self._pool.acquire() as conn:
            rows = await conn.fetch(
                _LIST_JOBS_SQL,
                org_id,
                queue,
                status_value,
                created_after,
                created_before,
                cursor_created_at,
                cursor_id,
                limit,
            )
        return [JobRecord.model_validate(dict(row)) for row in rows]

    async def claim_jobs(
        self,
        *,
        org_id: UUID,
        queues: list[str],
        limit: int,
        worker_id: UUID,
        lease_seconds: int,
        priority_aging_minutes: float = 0.0,
    ) -> list[JobRecord]:
        """Claim up to `limit` pending jobs respecting queue pause and concurrency policies."""
        unique_queues = sorted(set(queues))
        if not unique_queues or limit <= 0:
            return []

        use_aging = priority_aging_minutes > 0.0
        claim_sql = _CLAIM_JOBS_AGED_SQL if use_aging else _CLAIM_JOBS_SQL

        async def _fetch_claim_batch(
            conn: asyncpg.Connection,
            target_queues: list[str],
            batch_limit: int,
        ) -> list[JobRecord]:
            attempt_ids = [new_uuid7() for _ in range(batch_limit)]
            if use_aging:
                rows = await conn.fetch(
                    claim_sql,
                    org_id,
                    target_queues,
                    batch_limit,
                    worker_id,
                    attempt_ids,
                    lease_seconds,
                    priority_aging_minutes,
                )
            else:
                rows = await conn.fetch(
                    claim_sql,
                    org_id,
                    target_queues,
                    batch_limit,
                    worker_id,
                    attempt_ids,
                    lease_seconds,
                )
            return [JobRecord.model_validate(dict(row)) for row in rows]

        async with self._pool.acquire() as conn, conn.transaction():
            policy_rows = await conn.fetch(_GET_QUEUE_POLICIES_SQL, org_id, unique_queues)
            has_active_policy = any(
                bool(row["paused"]) or row["max_concurrency"] is not None for row in policy_rows
            )

            claimed_jobs: list[JobRecord] = []
            if not has_active_policy:
                claimed_jobs = await _fetch_claim_batch(conn, unique_queues, limit)
            else:
                policy_map = {str(row["name"]): row for row in policy_rows}
                remaining = limit
                for qname in unique_queues:
                    if remaining <= 0:
                        break
                    policy = policy_map.get(qname)
                    q_limit = remaining

                    if policy is not None:
                        if bool(policy["paused"]):
                            continue
                        if policy["max_concurrency"] is not None:
                            locked = await conn.fetchrow(_LOCK_QUEUE_POLICY_SQL, org_id, qname)
                            if locked is not None:
                                if bool(locked["paused"]):
                                    continue
                                locked_max = locked["max_concurrency"]
                                if locked_max is not None:
                                    running_count = int(
                                        await conn.fetchval(
                                            _COUNT_RUNNING_IN_QUEUE_SQL,
                                            org_id,
                                            qname,
                                        )
                                    )
                                    allowed = max(0, int(locked_max) - running_count)
                                    if allowed == 0:
                                        continue
                                    q_limit = min(remaining, allowed)

                    q_jobs = await _fetch_claim_batch(conn, [qname], q_limit)
                    claimed_jobs.extend(q_jobs)
                    remaining -= len(q_jobs)

            if claimed_jobs:
                assert_transition(JobStatus.PENDING, JobStatus.RUNNING)
                attempt_rows = [
                    (job.current_attempt_id, org_id, job.id, worker_id) for job in claimed_jobs
                ]
                await conn.executemany(_INSERT_JOB_ATTEMPT_SQL, attempt_rows)
                wf_rows = [(org_id, job.id) for job in claimed_jobs if job.workflow_id is not None]
                if wf_rows:
                    await conn.executemany(_MARK_WORKFLOW_STEP_RUNNING_SQL, wf_rows)

        return claimed_jobs

    async def heartbeat(
        self,
        *,
        org_id: UUID,
        job_id: UUID,
        attempt_id: UUID,
        worker_id: UUID,
        lease_s: int,
    ) -> HeartbeatResult:
        """Extend the lease for an active running attempt if fence conditions match."""
        async with self._pool.acquire() as conn:
            row = await conn.fetchrow(
                _HEARTBEAT_JOB_SQL,
                org_id,
                job_id,
                attempt_id,
                lease_s,
                worker_id,
            )
            if row is not None:
                return HeartbeatResult(
                    accepted=True,
                    stale=False,
                    cancel_requested=bool(row["cancel_requested"]),
                    lease_expires_at=row["lease_expires_at"],
                    status=JobStatus.RUNNING,
                )

            status_row = await conn.fetchrow(_GET_JOB_STATUS_SQL, org_id, job_id)
        if status_row is None:
            return HeartbeatResult(accepted=False, stale=True, reason="not_found")
        return HeartbeatResult(
            accepted=False,
            stale=True,
            status=JobStatus(str(status_row["status"])),
            reason="stale_attempt",
        )

    async def complete(
        self,
        *,
        org_id: UUID,
        job_id: UUID,
        attempt_id: UUID,
        worker_id: UUID,
        result: Any = None,
    ) -> AckResult:
        """Mark a fenced running job attempt as `succeeded` and close its attempt row."""
        async with self._pool.acquire() as conn, conn.transaction():
            row = await conn.fetchrow(
                _COMPLETE_JOB_SQL,
                org_id,
                job_id,
                attempt_id,
                result,
                worker_id,
            )
            if row is not None:
                target_status = JobStatus(str(row["status"]))
                queue_name = str(row["queue"])
                assert_transition(JobStatus.RUNNING, target_status)
                duration_ms = await conn.fetchval(
                    _CLOSE_JOB_ATTEMPT_SQL,
                    org_id,
                    attempt_id,
                    job_id,
                    "succeeded",
                    None,
                )
                wake_targets: list[tuple[UUID, str]] = []
                workflow_id: UUID | None = row["workflow_id"]
                if workflow_id is not None:
                    wake_targets = await on_workflow_job_terminal(
                        conn,
                        org_id=org_id,
                        job_id=job_id,
                        workflow_id=workflow_id,
                        step_status="succeeded",
                    )
                await increment_usage_daily(conn, org_id, jobs_succeeded=1)
                return AckResult(
                    accepted=True,
                    stale=False,
                    status=target_status.value,
                    queue=queue_name,
                    duration_s=(int(duration_ms) / 1000.0) if duration_ms is not None else None,
                    wake_targets=wake_targets,
                )

            status_row = await conn.fetchrow(_GET_JOB_STATUS_SQL, org_id, job_id)
        if status_row is None:
            return AckResult(accepted=False, stale=True, reason="not_found")
        return AckResult(
            accepted=False,
            stale=True,
            status=str(status_row["status"]),
            reason="stale_attempt",
        )

    async def fail(
        self,
        *,
        org_id: UUID,
        job_id: UUID,
        attempt_id: UUID,
        worker_id: UUID,
        error: str,
        retryable: bool,
        retry_after_s: int | float | None = None,
    ) -> AckResult:
        """Record a job failure with backoff retry or dead-lettering in one transaction."""
        async with self._pool.acquire() as conn, conn.transaction():
            meta_row = await conn.fetchrow(
                _GET_JOB_FOR_FAIL_SQL,
                org_id,
                job_id,
                attempt_id,
                worker_id,
            )
            if meta_row is None:
                status_row = await conn.fetchrow(_GET_JOB_STATUS_SQL, org_id, job_id)
                if status_row is None:
                    return AckResult(accepted=False, stale=True, reason="not_found")
                return AckResult(
                    accepted=False,
                    stale=True,
                    status=str(status_row["status"]),
                    reason="stale_attempt",
                )

            attempts = int(meta_row["attempts"])
            max_attempts = int(meta_row["max_attempts"])
            if retryable and attempts < max_attempts:
                base_s, cap_s = resolve_retry_params(
                    job_base_s=meta_row["job_base_s"],
                    job_cap_s=meta_row["job_cap_s"],
                    queue_base_s=meta_row["queue_base_s"],
                    queue_cap_s=meta_row["queue_cap_s"],
                )
                backoff_s = compute_backoff_s(
                    attempts,
                    base_s=base_s,
                    cap_s=cap_s,
                    retry_after_s=retry_after_s,
                )
            else:
                backoff_s = 0.0

            row = await conn.fetchrow(
                _FAIL_JOB_SQL,
                org_id,
                job_id,
                attempt_id,
                retryable,
                error,
                worker_id,
                backoff_s,
            )
            if row is None:
                status_row = await conn.fetchrow(_GET_JOB_STATUS_SQL, org_id, job_id)
                if status_row is None:
                    return AckResult(accepted=False, stale=True, reason="not_found")
                return AckResult(
                    accepted=False,
                    stale=True,
                    status=str(status_row["status"]),
                    reason="stale_attempt",
                )

            target_status = JobStatus(str(row["status"]))
            queue_name = str(row["queue"])
            assert_transition(JobStatus.RUNNING, target_status)
            outcome = "retry" if target_status == JobStatus.SCHEDULED else "failed"
            duration_ms = await conn.fetchval(
                _CLOSE_JOB_ATTEMPT_SQL,
                org_id,
                attempt_id,
                job_id,
                outcome,
                error,
            )
            wake_targets: list[tuple[UUID, str]] = []
            if target_status == JobStatus.DEAD:
                reason = error if error else "max attempts exceeded"
                await conn.execute(_INSERT_DEAD_LETTER_SQL, job_id, org_id, queue_name, reason)
                workflow_id: UUID | None = row["workflow_id"]
                if workflow_id is not None:
                    wake_targets = await on_workflow_job_terminal(
                        conn,
                        org_id=org_id,
                        job_id=job_id,
                        workflow_id=workflow_id,
                        step_status="failed",
                    )
            await increment_usage_daily(
                conn,
                org_id,
                jobs_failed=1,
                jobs_dead=1 if target_status == JobStatus.DEAD else 0,
            )

        return AckResult(
            accepted=True,
            stale=False,
            status=target_status.value,
            queue=queue_name,
            duration_s=(int(duration_ms) / 1000.0) if duration_ms is not None else None,
            wake_targets=wake_targets,
        )

    async def cancel_job(self, org_id: UUID, job_id: UUID) -> CancelJobResult:
        """Cancel a queued job immediately or flag a running job for cooperative cancellation."""
        async with self._pool.acquire() as conn, conn.transaction():
            current_row = await conn.fetchrow(_GET_JOB_SQL, org_id, job_id)
            if current_row is None:
                return CancelJobResult(job=None, outcome="not_found")

            current_job = JobRecord.model_validate(dict(current_row))
            if current_job.status == JobStatus.CANCELLED:
                return CancelJobResult(job=current_job, outcome="already_cancelled")
            if current_job.status in (JobStatus.SUCCEEDED, JobStatus.DEAD):
                return CancelJobResult(job=current_job, outcome="not_cancellable")

            updated_row = await conn.fetchrow(_CANCEL_JOB_SQL, org_id, job_id)
            if updated_row is None:
                refetched = await conn.fetchrow(_GET_JOB_SQL, org_id, job_id)
                if refetched is None:
                    return CancelJobResult(job=None, outcome="not_found")
                refetched_job = JobRecord.model_validate(dict(refetched))
                if refetched_job.status == JobStatus.CANCELLED:
                    return CancelJobResult(job=refetched_job, outcome="already_cancelled")
                return CancelJobResult(job=refetched_job, outcome="not_cancellable")

            updated_job = JobRecord.model_validate(dict(updated_row))
            if updated_job.status == JobStatus.CANCELLED:
                assert_transition(current_job.status, JobStatus.CANCELLED)
                await increment_usage_daily(conn, org_id, jobs_cancelled=1)
                return CancelJobResult(job=updated_job, outcome="cancelled")
            return CancelJobResult(job=updated_job, outcome="cancel_requested")

    async def ack_cancel(
        self,
        *,
        org_id: UUID,
        job_id: UUID,
        attempt_id: UUID,
        worker_id: UUID,
        reason: str = "cancel_requested",
    ) -> AckResult:
        """Acknowledge cooperative cancellation for a fenced running attempt."""
        async with self._pool.acquire() as conn, conn.transaction():
            row = await conn.fetchrow(
                _ACK_CANCEL_JOB_SQL,
                org_id,
                job_id,
                attempt_id,
                worker_id,
            )
            if row is not None:
                target_status = JobStatus(str(row["status"]))
                queue_name = str(row["queue"])
                assert_transition(JobStatus.RUNNING, target_status)
                duration_ms = await conn.fetchval(
                    _CLOSE_JOB_ATTEMPT_SQL,
                    org_id,
                    attempt_id,
                    job_id,
                    "cancelled",
                    reason,
                )
                wake_targets: list[tuple[UUID, str]] = []
                workflow_id: UUID | None = row["workflow_id"]
                if workflow_id is not None:
                    wake_targets = await on_workflow_job_terminal(
                        conn,
                        org_id=org_id,
                        job_id=job_id,
                        workflow_id=workflow_id,
                        step_status="cancelled",
                    )
                await increment_usage_daily(conn, org_id, jobs_cancelled=1)
                return AckResult(
                    accepted=True,
                    stale=False,
                    status=target_status.value,
                    queue=queue_name,
                    duration_s=(int(duration_ms) / 1000.0) if duration_ms is not None else None,
                    wake_targets=wake_targets,
                )

            status_row = await conn.fetchrow(_GET_JOB_STATUS_SQL, org_id, job_id)
        if status_row is None:
            return AckResult(accepted=False, stale=True, reason="not_found")
        return AckResult(
            accepted=False,
            stale=True,
            status=str(status_row["status"]),
            reason="stale_attempt",
        )

    async def list_dead_letters(
        self,
        *,
        org_id: UUID,
        queue: str | None = None,
        cursor_dead_at: datetime | None = None,
        cursor_job_id: UUID | None = None,
        limit: int = 50,
    ) -> list[DeadLetterRecord]:
        """List active dead-letter entries scoped to `org_id`."""
        async with self._pool.acquire() as conn:
            rows = await conn.fetch(
                _LIST_DEAD_LETTERS_SQL,
                org_id,
                queue,
                cursor_dead_at,
                cursor_job_id,
                limit,
            )
        return [DeadLetterRecord.model_validate(dict(row)) for row in rows]

    async def get_dead_letter(self, org_id: UUID, job_id: UUID) -> DeadLetterRecord | None:
        """Fetch a dead-letter entry by `(org_id, job_id)`."""
        async with self._pool.acquire() as conn:
            row = await conn.fetchrow(_GET_DEAD_LETTER_SQL, org_id, job_id)
        if row is None:
            return None
        return DeadLetterRecord.model_validate(dict(row))

    async def retry_dead_job(self, org_id: UUID, job_id: UUID) -> JobRecord | None:
        """Reset a dead job to `pending` (`attempts = 0`) and mark its DLQ entry retried."""
        async with self._pool.acquire() as conn, conn.transaction():
            row = await conn.fetchrow(_RETRY_DEAD_JOB_SQL, org_id, job_id)
            if row is None:
                return None
            job = JobRecord.model_validate(dict(row))
            assert_transition(JobStatus.DEAD, job.status)
            await conn.execute(_MARK_DEAD_LETTER_RETRIED_SQL, org_id, job_id)
        return job

    async def discard_dead_letter(self, org_id: UUID, job_id: UUID) -> DeadLetterRecord | None:
        """Soft-discard an active dead-letter entry."""
        async with self._pool.acquire() as conn:
            row = await conn.fetchrow(_DISCARD_DEAD_LETTER_SQL, org_id, job_id)
        if row is None:
            return None
        return DeadLetterRecord.model_validate(dict(row))
