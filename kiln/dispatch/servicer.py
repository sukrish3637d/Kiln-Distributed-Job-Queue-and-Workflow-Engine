import asyncio
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from typing import Any, TypeVar
from uuid import UUID

import asyncpg
import grpc
import orjson
import structlog
from opentelemetry import trace

from kiln.auth.hashing import verify_secret
from kiln.auth.keys import AuthContext, Role, parse_api_key
from kiln.config import Settings
from kiln.observability.metrics import (
    DLQ_ACTIONS_TOTAL,
    GRPC_REQUEST_DURATION_SECONDS,
    GRPC_REQUESTS_TOTAL,
    HEARTBEAT_ACTIVE_STREAMS,
    JOB_DURATION_SECONDS,
    JOB_WAIT_SECONDS,
    JOBS_CLAIMED_TOTAL,
    JOBS_COMPLETED_TOTAL,
)
from kiln.queue.wakeup import WakeupBus
from kiln.store.repo_jobs import JobRepository
from kiln.store.repo_orgs import OrgRepository
from kiln.store.repo_workers import WorkerRepository
from kiln.v1 import dispatcher_pb2, dispatcher_pb2_grpc

_logger = structlog.get_logger(__name__)
_DISPATCH_ROLES: frozenset[Role] = frozenset({Role.ADMIN, Role.DEVELOPER})
_T = TypeVar("_T")


def _set_span_attrs(**attrs: str) -> None:
    span = trace.get_current_span()
    if span is not None and span.is_recording():
        for key, value in attrs.items():
            span.set_attribute(key, value)


def _extract_grpc_code(exc: BaseException, context: grpc.aio.ServicerContext) -> str:
    code = context.code() if hasattr(context, "code") else None
    if code is not None and code != grpc.StatusCode.OK:
        return str(getattr(code, "name", code))
    if isinstance(exc, grpc.RpcError):
        rpc_code = exc.code()
        return str(getattr(rpc_code, "name", rpc_code))
    return "INTERNAL"


class DispatcherServicer(dispatcher_pb2_grpc.DispatcherServicer):
    """gRPC Dispatcher service for worker registration, claiming, heartbeats, and acks."""

    def __init__(
        self,
        pool: asyncpg.Pool,
        wakeup: WakeupBus | None,
        settings: Settings,
    ) -> None:
        self._settings = settings
        self._wakeup = wakeup
        self._org_repo = OrgRepository(pool)
        self._job_repo = JobRepository(pool)
        self._worker_repo = WorkerRepository(pool)

    async def _tracked_unary(
        self,
        method: str,
        context: grpc.aio.ServicerContext,
        fn: Callable[[], Awaitable[_T]],
    ) -> _T:
        start_t = time.monotonic()
        code_name = "OK"
        try:
            return await fn()
        except BaseException as exc:
            code_name = _extract_grpc_code(exc, context)
            raise
        finally:
            elapsed = max(0.0, time.monotonic() - start_t)
            GRPC_REQUESTS_TOTAL.labels(method=method, code=code_name).inc()
            GRPC_REQUEST_DURATION_SECONDS.labels(method=method).observe(elapsed)

    async def _authenticate(
        self,
        context: grpc.aio.ServicerContext,
        allowed_roles: frozenset[Role],
    ) -> AuthContext:
        metadata = context.invocation_metadata() or ()
        auth_header: str | None = None
        for key, value in metadata:
            if str(key).lower() == "authorization":
                auth_header = value.decode("utf-8") if isinstance(value, bytes) else str(value)
                break

        if auth_header is None:
            await context.abort(grpc.StatusCode.UNAUTHENTICATED, "Missing Authorization metadata.")
            raise RuntimeError("unreachable")

        scheme, _, token = auth_header.partition(" ")
        if scheme.lower() != "bearer" or not token:
            await context.abort(
                grpc.StatusCode.UNAUTHENTICATED,
                "Authorization metadata must use Bearer token.",
            )
            raise RuntimeError("unreachable")

        parsed = parse_api_key(token)
        if parsed is None:
            await context.abort(grpc.StatusCode.UNAUTHENTICATED, "Invalid API key format.")
            raise RuntimeError("unreachable")
        prefix, secret = parsed

        key_record = await self._org_repo.lookup_api_key_by_prefix(prefix)
        if key_record is None or key_record.revoked_at is not None:
            await context.abort(
                grpc.StatusCode.UNAUTHENTICATED,
                "Invalid or revoked API key.",
            )
            raise RuntimeError("unreachable")

        if not await verify_secret(key_record.key_hash, secret):
            await context.abort(grpc.StatusCode.UNAUTHENTICATED, "Invalid API key.")
            raise RuntimeError("unreachable")

        if key_record.role not in allowed_roles:
            await context.abort(
                grpc.StatusCode.PERMISSION_DENIED,
                "Insufficient permissions for dispatcher operation.",
            )
            raise RuntimeError("unreachable")

        await self._org_repo.touch_api_key_last_used(key_record.org_id, key_record.id)
        _set_span_attrs(**{"kiln.org_id": str(key_record.org_id)})
        return AuthContext(org_id=key_record.org_id, key_id=key_record.id, role=key_record.role)

    async def _parse_uuid(
        self,
        raw_value: str,
        field_name: str,
        context: grpc.aio.ServicerContext,
    ) -> UUID:
        try:
            return UUID(raw_value)
        except ValueError as exc:
            await context.abort(
                grpc.StatusCode.INVALID_ARGUMENT,
                f"Invalid UUID for {field_name}.",
            )
            raise RuntimeError("unreachable") from exc

    async def Register(
        self,
        request: Any,
        context: grpc.aio.ServicerContext,
    ) -> Any:
        """Register a worker and return its server-assigned UUIDv7."""

        async def _impl() -> Any:
            auth = await self._authenticate(context, _DISPATCH_ROLES)
            queues = [q for q in request.queues if q]
            if not request.hostname or request.pid <= 0 or request.concurrency <= 0 or not queues:
                await context.abort(
                    grpc.StatusCode.INVALID_ARGUMENT,
                    "hostname, pid > 0, concurrency > 0, and non-empty queues are required.",
                )
                raise RuntimeError("unreachable")

            worker = await self._worker_repo.register(
                org_id=auth.org_id,
                hostname=request.hostname,
                pid=request.pid,
                queues=queues,
                concurrency=request.concurrency,
                version=request.sdk_version or "unknown",
            )
            _set_span_attrs(**{"kiln.worker_id": str(worker.id)})
            return dispatcher_pb2.RegisterResponse(
                worker_id=str(worker.id),
                org_id=str(worker.org_id),
            )

        return await self._tracked_unary("Register", context, _impl)

    async def Claim(
        self,
        request: Any,
        context: grpc.aio.ServicerContext,
    ) -> Any:
        """Claim pending jobs immediately or long-poll via WakeupBus up to `wait_ms`."""

        async def _impl() -> Any:
            auth = await self._authenticate(context, _DISPATCH_ROLES)
            worker_id = await self._parse_uuid(request.worker_id, "worker_id", context)
            _set_span_attrs(**{"kiln.worker_id": str(worker_id)})

            queues = [q for q in request.queues if q]
            if not queues:
                await context.abort(
                    grpc.StatusCode.INVALID_ARGUMENT,
                    "queues must be non-empty.",
                )
                raise RuntimeError("unreachable")

            max_jobs = 1 if request.max_jobs <= 0 else min(request.max_jobs, 100)
            lease_s = (
                self._settings.default_lease_s
                if request.lease_s <= 0
                else max(5, min(request.lease_s, 3600))
            )
            wait_ms = max(0, min(request.wait_ms, self._settings.claim_max_wait_ms))
            deadline = time.monotonic() + (wait_ms / 1000.0)

            jobs = await self._job_repo.claim_jobs(
                org_id=auth.org_id,
                queues=queues,
                limit=max_jobs,
                worker_id=worker_id,
                lease_seconds=lease_s,
                priority_aging_minutes=self._settings.priority_aging_minutes,
            )
            while not jobs and wait_ms > 0:
                remaining_s = deadline - time.monotonic()
                if remaining_s <= 0:
                    break
                wait_interval = min(remaining_s, self._settings.claim_poll_interval_s)
                if self._wakeup is not None:
                    await self._wakeup.wait_for_wake(auth.org_id, queues, wait_interval)
                else:
                    await asyncio.sleep(wait_interval)
                jobs = await self._job_repo.claim_jobs(
                    org_id=auth.org_id,
                    queues=queues,
                    limit=max_jobs,
                    worker_id=worker_id,
                    lease_seconds=lease_s,
                    priority_aging_minutes=self._settings.priority_aging_minutes,
                )

            for job in jobs:
                JOBS_CLAIMED_TOTAL.labels(queue=job.queue).inc()
                wait_s = max(0.0, (job.updated_at - job.run_at).total_seconds())
                JOB_WAIT_SECONDS.labels(queue=job.queue).observe(wait_s)

            claimed_pb = [
                dispatcher_pb2.ClaimedJob(
                    job_id=str(job.id),
                    attempt_id=str(job.current_attempt_id),
                    queue=job.queue,
                    payload_json=orjson.dumps(job.payload),
                    payload_meta_json=orjson.dumps(job.payload_meta),
                    attempts=job.attempts,
                    max_attempts=job.max_attempts,
                    timeout_s=job.timeout_s,
                    lease_expires_at_unix_ms=(
                        int(job.lease_expires_at.timestamp() * 1000)
                        if job.lease_expires_at is not None
                        else 0
                    ),
                )
                for job in jobs
            ]
            return dispatcher_pb2.ClaimResponse(jobs=claimed_pb)

        return await self._tracked_unary("Claim", context, _impl)

    async def Heartbeat(
        self,
        request_iterator: AsyncIterator[Any],
        context: grpc.aio.ServicerContext,
    ) -> AsyncIterator[Any]:
        """Extend job leases and touch worker liveness over a bidirectional stream."""
        HEARTBEAT_ACTIVE_STREAMS.inc()
        start_t = time.monotonic()
        code_name = "OK"
        try:
            auth = await self._authenticate(context, _DISPATCH_ROLES)

            async for req in request_iterator:
                worker_id = await self._parse_uuid(req.worker_id, "worker_id", context)
                job_id = await self._parse_uuid(req.job_id, "job_id", context)
                attempt_id = await self._parse_uuid(req.attempt_id, "attempt_id", context)
                lease_s = (
                    self._settings.default_lease_s
                    if req.lease_s <= 0
                    else max(5, min(req.lease_s, 3600))
                )

                hb = await self._job_repo.heartbeat(
                    org_id=auth.org_id,
                    job_id=job_id,
                    attempt_id=attempt_id,
                    worker_id=worker_id,
                    lease_s=lease_s,
                )
                try:
                    await self._worker_repo.touch(auth.org_id, worker_id)
                except Exception as exc:
                    _logger.warning(
                        "worker_touch_failed",
                        org_id=str(auth.org_id),
                        worker_id=str(worker_id),
                        error=str(exc),
                    )

                lease_ms = (
                    int(hb.lease_expires_at.timestamp() * 1000)
                    if hb.lease_expires_at is not None
                    else 0
                )
                yield dispatcher_pb2.HeartbeatResponse(
                    job_id=str(job_id),
                    attempt_id=str(attempt_id),
                    accepted=hb.accepted,
                    cancel_requested=hb.cancel_requested,
                    stale=hb.stale,
                    lease_expires_at_unix_ms=lease_ms,
                    reason=hb.reason,
                )
        except BaseException as exc:
            code_name = _extract_grpc_code(exc, context)
            raise
        finally:
            HEARTBEAT_ACTIVE_STREAMS.dec()
            elapsed = max(0.0, time.monotonic() - start_t)
            GRPC_REQUESTS_TOTAL.labels(method="Heartbeat", code=code_name).inc()
            GRPC_REQUEST_DURATION_SECONDS.labels(method="Heartbeat").observe(elapsed)

    async def _publish_wake_targets(self, wake_targets: list[tuple[UUID, str]]) -> None:
        if self._wakeup is None or not wake_targets:
            return
        for org_id, queue in dict.fromkeys(wake_targets):
            await self._wakeup.publish(org_id, queue)

    async def Complete(
        self,
        request: Any,
        context: grpc.aio.ServicerContext,
    ) -> Any:
        """Acknowledge successful completion of a fenced job attempt."""

        async def _impl() -> Any:
            auth = await self._authenticate(context, _DISPATCH_ROLES)
            worker_id = await self._parse_uuid(request.worker_id, "worker_id", context)
            job_id = await self._parse_uuid(request.job_id, "job_id", context)
            attempt_id = await self._parse_uuid(request.attempt_id, "attempt_id", context)
            _set_span_attrs(**{"kiln.worker_id": str(worker_id), "kiln.job_id": str(job_id)})

            try:
                result = orjson.loads(request.result_json) if request.result_json else None
            except orjson.JSONDecodeError as exc:
                await context.abort(
                    grpc.StatusCode.INVALID_ARGUMENT,
                    "result_json must be valid JSON.",
                )
                raise RuntimeError("unreachable") from exc

            ack = await self._job_repo.complete(
                org_id=auth.org_id,
                job_id=job_id,
                attempt_id=attempt_id,
                worker_id=worker_id,
                result=result,
            )
            if ack.accepted and ack.queue is not None:
                _set_span_attrs(**{"kiln.queue": ack.queue})
                JOBS_COMPLETED_TOTAL.labels(queue=ack.queue, outcome="succeeded").inc()
                if ack.duration_s is not None:
                    JOB_DURATION_SECONDS.labels(queue=ack.queue, outcome="succeeded").observe(
                        ack.duration_s
                    )
            await self._publish_wake_targets(ack.wake_targets)
            return dispatcher_pb2.Ack(
                accepted=ack.accepted,
                stale=ack.stale,
                status=ack.status,
                reason=ack.reason,
            )

        return await self._tracked_unary("Complete", context, _impl)

    async def Fail(
        self,
        request: Any,
        context: grpc.aio.ServicerContext,
    ) -> Any:
        """Record failure of a fenced job attempt, rescheduling or dead-lettering it."""

        async def _impl() -> Any:
            auth = await self._authenticate(context, _DISPATCH_ROLES)
            worker_id = await self._parse_uuid(request.worker_id, "worker_id", context)
            job_id = await self._parse_uuid(request.job_id, "job_id", context)
            attempt_id = await self._parse_uuid(request.attempt_id, "attempt_id", context)
            _set_span_attrs(**{"kiln.worker_id": str(worker_id), "kiln.job_id": str(job_id)})
            retry_after_s = (
                int(request.retry_after_s) if request.HasField("retry_after_s") else None
            )

            ack = await self._job_repo.fail(
                org_id=auth.org_id,
                job_id=job_id,
                attempt_id=attempt_id,
                worker_id=worker_id,
                error=request.error,
                retryable=bool(request.retryable),
                retry_after_s=retry_after_s,
            )
            if ack.accepted and ack.queue is not None:
                _set_span_attrs(**{"kiln.queue": ack.queue})
                outcome = "dead" if ack.status == "dead" else "retry"
                JOBS_COMPLETED_TOTAL.labels(queue=ack.queue, outcome=outcome).inc()
                if ack.duration_s is not None:
                    JOB_DURATION_SECONDS.labels(queue=ack.queue, outcome=outcome).observe(
                        ack.duration_s
                    )
                if ack.status == "dead":
                    DLQ_ACTIONS_TOTAL.labels(action="inserted").inc()
            await self._publish_wake_targets(ack.wake_targets)
            return dispatcher_pb2.Ack(
                accepted=ack.accepted,
                stale=ack.stale,
                status=ack.status,
                reason=ack.reason,
            )

        return await self._tracked_unary("Fail", context, _impl)

    async def AckCancel(
        self,
        request: Any,
        context: grpc.aio.ServicerContext,
    ) -> Any:
        """Acknowledge cooperative cancellation of a fenced running job attempt."""

        async def _impl() -> Any:
            auth = await self._authenticate(context, _DISPATCH_ROLES)
            worker_id = await self._parse_uuid(request.worker_id, "worker_id", context)
            job_id = await self._parse_uuid(request.job_id, "job_id", context)
            attempt_id = await self._parse_uuid(request.attempt_id, "attempt_id", context)
            _set_span_attrs(**{"kiln.worker_id": str(worker_id), "kiln.job_id": str(job_id)})

            ack = await self._job_repo.ack_cancel(
                org_id=auth.org_id,
                job_id=job_id,
                attempt_id=attempt_id,
                worker_id=worker_id,
                reason=request.reason or "cancel_requested",
            )
            if ack.accepted and ack.queue is not None:
                _set_span_attrs(**{"kiln.queue": ack.queue})
                JOBS_COMPLETED_TOTAL.labels(queue=ack.queue, outcome="cancelled").inc()
                if ack.duration_s is not None:
                    JOB_DURATION_SECONDS.labels(queue=ack.queue, outcome="cancelled").observe(
                        ack.duration_s
                    )
            await self._publish_wake_targets(ack.wake_targets)
            return dispatcher_pb2.Ack(
                accepted=ack.accepted,
                stale=ack.stale,
                status=ack.status,
                reason=ack.reason,
            )

        return await self._tracked_unary("AckCancel", context, _impl)
