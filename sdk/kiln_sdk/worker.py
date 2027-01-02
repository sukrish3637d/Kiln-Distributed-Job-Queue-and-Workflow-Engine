import asyncio
import contextlib
import inspect
import math
import os
import signal
import socket
import traceback
from dataclasses import dataclass
from typing import Any

import grpc
import orjson
import structlog

from kiln_sdk._proto import dispatcher_pb2, dispatcher_pb2_grpc
from kiln_sdk.context import JobContext, JobHandler
from kiln_sdk.exceptions import Permanent, Retry
from kiln_sdk.models import ClaimedJob

try:
    from opentelemetry import propagate as _otel_propagate
    from opentelemetry import trace as _otel_trace

    _HAS_OTEL = True
except ImportError:  # pragma: no cover
    _HAS_OTEL = False

_logger = structlog.get_logger(__name__)


def _start_job_span(job: ClaimedJob) -> contextlib.AbstractContextManager[Any]:
    if not _HAS_OTEL:
        return contextlib.nullcontext()
    carrier: dict[str, str] = {
        str(k): str(v)
        for k, v in job.payload_meta.items()
        if k in ("traceparent", "tracestate") and isinstance(v, str) and v
    }
    parent_ctx = _otel_propagate.extract(carrier)
    tracer = _otel_trace.get_tracer("kiln_sdk.worker")
    return tracer.start_as_current_span(
        "kiln.job.execute",
        context=parent_ctx,
        kind=_otel_trace.SpanKind.CONSUMER,
        attributes={
            "kiln.job_id": job.job_id,
            "kiln.attempt_id": job.attempt_id,
            "kiln.queue": job.queue,
            "kiln.attempt_no": job.attempts,
        },
    )


def _record_span_error(span: Any, exc: BaseException) -> None:
    if not _HAS_OTEL or span is None:
        return
    span.record_exception(exc)
    span.set_status(_otel_trace.Status(_otel_trace.StatusCode.ERROR, str(exc)))


@dataclass(slots=True)
class _ActiveJob:
    task: asyncio.Task[None]
    ctx: JobContext
    job: ClaimedJob


def _install_signal_handlers(
    loop: asyncio.AbstractEventLoop,
    stop_event: asyncio.Event,
) -> None:
    signals = [signal.SIGINT]
    if hasattr(signal, "SIGTERM"):
        signals.append(signal.SIGTERM)

    for sig in signals:
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            signal.signal(sig, lambda *_args: loop.call_soon_threadsafe(stop_event.set))


async def _wait_interruptible(stop_event: asyncio.Event, timeout_s: float) -> bool:
    """Sleep up to `timeout_s`, returning `True` immediately if `stop_event` is set."""
    if timeout_s <= 0:
        return stop_event.is_set()
    try:
        await asyncio.wait_for(stop_event.wait(), timeout=timeout_s)
        return True
    except TimeoutError:
        return False


class Worker:
    """Async gRPC worker executing registered Kiln queue handlers."""

    def __init__(
        self,
        *,
        addr: str,
        api_key: str,
        queues: list[str],
        concurrency: int = 32,
        lease_s: int = 30,
        heartbeat_interval_s: float = 10.0,
        wait_ms: int = 5000,
        drain_timeout_s: float = 30.0,
        sdk_version: str = "0.1.0",
    ) -> None:
        if not queues or any(not q for q in queues):
            raise ValueError("queues must be a non-empty list of non-empty queue names.")
        if concurrency < 1:
            raise ValueError("concurrency must be >= 1.")
        if lease_s < 5:
            raise ValueError("lease_s must be >= 5.")
        if not (0 < heartbeat_interval_s < lease_s):
            raise ValueError(
                "heartbeat_interval_s must satisfy 0 < heartbeat_interval_s < lease_s."
            )
        if wait_ms < 0:
            raise ValueError("wait_ms must be >= 0.")
        if drain_timeout_s < 0:
            raise ValueError("drain_timeout_s must be >= 0.")

        self._addr = addr
        self._api_key = api_key
        self._queues = list(dict.fromkeys(queues))
        self._concurrency = concurrency
        self._lease_s = lease_s
        self._heartbeat_interval_s = heartbeat_interval_s
        self._wait_ms = wait_ms
        self._drain_timeout_s = drain_timeout_s
        self._sdk_version = sdk_version

        self._handlers: dict[str, JobHandler] = {}
        self._active: dict[str, _ActiveJob] = {}
        self._worker_id: str | None = None

    @property
    def in_flight(self) -> int:
        """Number of currently executing job attempts."""
        return len(self._active)

    @property
    def worker_id(self) -> str | None:
        """Server-assigned worker UUIDv7 after registration, or `None` before `run()`."""
        return self._worker_id

    @property
    def _metadata(self) -> tuple[tuple[str, str], ...]:
        items: list[tuple[str, str]] = [("authorization", f"Bearer {self._api_key}")]
        if _HAS_OTEL:
            carrier: dict[str, str] = {}
            _otel_propagate.inject(carrier)
            for key, value in carrier.items():
                items.append((key.lower(), value))
        return tuple(items)

    def handle(self, queue: str) -> Any:
        """Register an async job handler coroutine for `queue`."""
        if not queue:
            raise ValueError("queue name must be non-empty.")

        def decorator(fn: JobHandler) -> JobHandler:
            if not inspect.iscoroutinefunction(fn):
                raise TypeError(f"Handler for queue '{queue}' must be an async def coroutine.")
            self._handlers[queue] = fn
            return fn

        return decorator

    async def run(self, *, stop_event: asyncio.Event | None = None) -> None:
        """Register worker, claim/execute jobs, send heartbeats, and drain on shutdown."""
        missing = [q for q in self._queues if q not in self._handlers]
        if missing:
            raise ValueError(f"Missing handlers for configured queues: {', '.join(missing)}")

        resolved_stop = stop_event if stop_event is not None else asyncio.Event()
        if stop_event is None:
            _install_signal_handlers(asyncio.get_running_loop(), resolved_stop)

        async with grpc.aio.insecure_channel(self._addr) as channel:
            stub = dispatcher_pb2_grpc.DispatcherStub(channel)  # type: ignore[no-untyped-call]
            reg_resp = await stub.Register(
                dispatcher_pb2.RegisterRequest(
                    hostname=socket.gethostname(),
                    pid=os.getpid(),
                    queues=self._queues,
                    concurrency=self._concurrency,
                    sdk_version=self._sdk_version,
                ),
                metadata=self._metadata,
            )
            self._worker_id = str(reg_resp.worker_id)
            _logger.info(
                "worker_registered",
                worker_id=self._worker_id,
                org_id=str(reg_resp.org_id),
                queues=self._queues,
                concurrency=self._concurrency,
            )

            hb_stop = asyncio.Event()
            hb_task = asyncio.create_task(self._heartbeat_loop(stub, hb_stop))
            try:
                await self._claim_loop(stub, resolved_stop)
            finally:
                await self._drain_in_flight()
                hb_stop.set()
                with contextlib.suppress(asyncio.CancelledError):
                    await hb_task

    async def _drain_in_flight(self) -> None:
        active_snapshot = list(self._active.values())
        if not active_snapshot:
            return

        tasks = [item.task for item in active_snapshot]
        _logger.info("worker_draining", in_flight=len(tasks), timeout_s=self._drain_timeout_s)
        _, pending = await asyncio.wait(tasks, timeout=self._drain_timeout_s)
        if not pending:
            return

        for item in active_snapshot:
            if item.task in pending:
                item.ctx.request_cancel("shutdown")
                item.task.cancel()

        await asyncio.gather(*pending, return_exceptions=True)

    async def _heartbeat_loop(self, stub: Any, hb_stop: asyncio.Event) -> None:
        backoff_s = 0.5
        while not hb_stop.is_set():
            call = stub.Heartbeat(metadata=self._metadata)
            writer_task = asyncio.create_task(self._heartbeat_writer(call, hb_stop))
            try:
                async for resp in call:
                    backoff_s = 0.5
                    self._handle_heartbeat_response(resp)
            except grpc.aio.AioRpcError as exc:
                if not hb_stop.is_set():
                    _logger.warning(
                        "heartbeat_stream_error",
                        worker_id=self._worker_id,
                        code=str(exc.code()),
                        details=exc.details(),
                    )
            except Exception as exc:
                if not hb_stop.is_set():
                    _logger.warning(
                        "heartbeat_stream_unexpected_error",
                        worker_id=self._worker_id,
                        error=str(exc),
                    )
            finally:
                if not writer_task.done():
                    writer_task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await writer_task

            if hb_stop.is_set():
                return

            if await _wait_interruptible(hb_stop, backoff_s):
                return
            backoff_s = min(backoff_s * 2.0, 5.0)

    async def _heartbeat_writer(self, call: Any, hb_stop: asyncio.Event) -> None:
        assert self._worker_id is not None
        try:
            while not hb_stop.is_set():
                if await _wait_interruptible(hb_stop, self._heartbeat_interval_s):
                    break
                for attempt_id, item in list(self._active.items()):
                    if item.ctx.cancelled.is_set():
                        continue
                    await call.write(
                        dispatcher_pb2.HeartbeatRequest(
                            worker_id=self._worker_id,
                            job_id=item.job.job_id,
                            attempt_id=attempt_id,
                            lease_s=self._lease_s,
                        )
                    )
            await call.done_writing()
        except (grpc.aio.AioRpcError, asyncio.InvalidStateError):
            return

    def _handle_heartbeat_response(self, resp: Any) -> None:
        attempt_id = str(resp.attempt_id)
        item = self._active.get(attempt_id)
        if item is None:
            return

        if resp.accepted and not resp.stale:
            item.ctx.mark_lease_extended(self._lease_s)
            if resp.cancel_requested and not item.ctx.cancelled.is_set():
                item.ctx.request_cancel("cancel_requested")
                item.task.cancel()
            return

        if resp.cancel_requested:
            if not item.ctx.cancelled.is_set():
                item.ctx.request_cancel("cancel_requested")
                item.task.cancel()
            return

        if not item.ctx.cancelled.is_set():
            item.ctx.request_cancel("lease_lost")
            _logger.warning(
                "heartbeat_lease_lost",
                job_id=str(resp.job_id),
                attempt_id=attempt_id,
                reason=str(resp.reason),
            )
            item.task.cancel()

    async def _acquire_slots(
        self,
        sem: asyncio.Semaphore,
        stop_event: asyncio.Event,
    ) -> int:
        sem_task = asyncio.create_task(sem.acquire())
        stop_task = asyncio.create_task(stop_event.wait())
        try:
            done, pending = await asyncio.wait(
                {sem_task, stop_task},
                return_when=asyncio.FIRST_COMPLETED,
            )
            for p in pending:
                p.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await asyncio.gather(*pending, return_exceptions=True)

            if stop_event.is_set():
                if sem_task in done and not sem_task.cancelled():
                    sem.release()
                return 0
        except BaseException:
            if not sem_task.done():
                sem_task.cancel()
            elif not sem_task.cancelled() and sem_task.exception() is None:
                sem.release()
            if not stop_task.done():
                stop_task.cancel()
            raise

        acquired = 1
        while acquired < self._concurrency and not sem.locked():
            await sem.acquire()
            acquired += 1
        return acquired

    async def _claim_loop(self, stub: Any, stop_event: asyncio.Event) -> None:
        assert self._worker_id is not None
        sem = asyncio.Semaphore(self._concurrency)
        backoff_s = 0.5

        while not stop_event.is_set():
            acquired = await self._acquire_slots(sem, stop_event)
            if acquired == 0:
                return

            claimed_count = 0
            try:
                resp = await stub.Claim(
                    dispatcher_pb2.ClaimRequest(
                        worker_id=self._worker_id,
                        queues=self._queues,
                        max_jobs=acquired,
                        lease_s=self._lease_s,
                        wait_ms=self._wait_ms,
                    ),
                    metadata=self._metadata,
                )
                backoff_s = 0.5
                claimed_jobs = list(resp.jobs)
                claimed_count = len(claimed_jobs)

                for pb_job in claimed_jobs:
                    self._spawn_job(stub, sem, pb_job)
            except grpc.aio.AioRpcError as exc:
                _logger.warning(
                    "claim_rpc_failed",
                    worker_id=self._worker_id,
                    code=str(exc.code()),
                    details=exc.details(),
                )
                if await _wait_interruptible(stop_event, backoff_s):
                    return
                backoff_s = min(backoff_s * 2.0, 5.0)
            finally:
                unused = acquired - claimed_count
                for _ in range(max(0, unused)):
                    sem.release()

    def _spawn_job(self, stub: Any, sem: asyncio.Semaphore, pb_job: Any) -> None:
        assert self._worker_id is not None
        payload = orjson.loads(pb_job.payload_json) if pb_job.payload_json else {}
        payload_meta = orjson.loads(pb_job.payload_meta_json) if pb_job.payload_meta_json else {}
        job = ClaimedJob(
            job_id=str(pb_job.job_id),
            attempt_id=str(pb_job.attempt_id),
            queue=str(pb_job.queue),
            payload=payload,
            payload_meta=payload_meta,
            attempts=int(pb_job.attempts),
            max_attempts=int(pb_job.max_attempts),
            timeout_s=int(pb_job.timeout_s),
            lease_expires_at_unix_ms=int(pb_job.lease_expires_at_unix_ms),
        )
        ctx = JobContext(
            job_id=job.job_id,
            attempt_id=job.attempt_id,
            worker_id=self._worker_id,
            queue=job.queue,
            attempts=job.attempts,
            max_attempts=job.max_attempts,
            timeout_s=job.timeout_s,
            lease_s=self._lease_s,
        )
        task = asyncio.create_task(self._execute_job(stub, sem, job, ctx))
        self._active[job.attempt_id] = _ActiveJob(task=task, ctx=ctx, job=job)

    async def _execute_job(
        self,
        stub: Any,
        sem: asyncio.Semaphore,
        job: ClaimedJob,
        ctx: JobContext,
    ) -> None:
        handler = self._handlers[job.queue]
        try:
            with _start_job_span(job) as span:
                try:
                    async with asyncio.timeout(job.timeout_s):
                        result = await handler(ctx, job)
                except asyncio.CancelledError as exc:
                    _record_span_error(span, exc)
                    if ctx.cancel_reason == "lease_lost":
                        _logger.warning(
                            "job_cancelled_lease_lost",
                            job_id=job.job_id,
                            attempt_id=job.attempt_id,
                        )
                        return
                    if ctx.cancel_reason == "shutdown":
                        await self._safe_fail(
                            stub,
                            job,
                            error="worker shutting down",
                            retryable=True,
                        )
                        return
                    if ctx.cancel_reason == "cancel_requested":
                        await self._safe_ack_cancel(
                            stub,
                            job,
                            reason="cancel_requested",
                        )
                        return
                    raise
                except Permanent as exc:
                    _record_span_error(span, exc)
                    await self._safe_fail(
                        stub,
                        job,
                        error=str(exc) or "permanent failure",
                        retryable=False,
                    )
                    return
                except Retry as exc:
                    _record_span_error(span, exc)
                    retry_after_s: int | None = None
                    if exc.after is not None:
                        retry_after_s = min(2_147_483_647, math.ceil(exc.after))
                    await self._safe_fail(
                        stub,
                        job,
                        error=str(exc) or "retry requested",
                        retryable=True,
                        retry_after_s=retry_after_s,
                    )
                    return
                except TimeoutError as exc:
                    _record_span_error(span, exc)
                    ctx.request_cancel("timeout")
                    await self._safe_fail(
                        stub,
                        job,
                        error=f"job timed out after {job.timeout_s}s",
                        retryable=True,
                    )
                    return
                except Exception as exc:
                    _record_span_error(span, exc)
                    tb = traceback.format_exc()[:8000]
                    await self._safe_fail(stub, job, error=tb, retryable=True)
                    return

                result_json = b"" if result is None else orjson.dumps(result)
                await self._safe_complete(stub, job, result_json)
        finally:
            self._active.pop(job.attempt_id, None)
            sem.release()

    async def _safe_complete(
        self,
        stub: Any,
        job: ClaimedJob,
        result_json: bytes,
    ) -> None:
        assert self._worker_id is not None
        try:
            ack = await stub.Complete(
                dispatcher_pb2.CompleteRequest(
                    worker_id=self._worker_id,
                    job_id=job.job_id,
                    attempt_id=job.attempt_id,
                    result_json=result_json,
                ),
                metadata=self._metadata,
            )
            if ack.stale or not ack.accepted:
                _logger.warning(
                    "stale_attempt",
                    operation="complete",
                    job_id=job.job_id,
                    attempt_id=job.attempt_id,
                    status=str(ack.status),
                    reason=str(ack.reason),
                )
        except grpc.aio.AioRpcError as exc:
            _logger.warning(
                "complete_rpc_failed",
                job_id=job.job_id,
                attempt_id=job.attempt_id,
                code=str(exc.code()),
                details=exc.details(),
            )

    async def _safe_fail(
        self,
        stub: Any,
        job: ClaimedJob,
        *,
        error: str,
        retryable: bool,
        retry_after_s: int | None = None,
    ) -> None:
        assert self._worker_id is not None
        try:
            if retry_after_s is not None:
                req = dispatcher_pb2.FailRequest(
                    worker_id=self._worker_id,
                    job_id=job.job_id,
                    attempt_id=job.attempt_id,
                    error=error,
                    retryable=retryable,
                    retry_after_s=retry_after_s,
                )
            else:
                req = dispatcher_pb2.FailRequest(
                    worker_id=self._worker_id,
                    job_id=job.job_id,
                    attempt_id=job.attempt_id,
                    error=error,
                    retryable=retryable,
                )
            ack = await stub.Fail(req, metadata=self._metadata)
            if ack.stale or not ack.accepted:
                _logger.warning(
                    "stale_attempt",
                    operation="fail",
                    job_id=job.job_id,
                    attempt_id=job.attempt_id,
                    status=str(ack.status),
                    reason=str(ack.reason),
                )
        except grpc.aio.AioRpcError as exc:
            _logger.warning(
                "fail_rpc_failed",
                job_id=job.job_id,
                attempt_id=job.attempt_id,
                code=str(exc.code()),
                details=exc.details(),
            )

    async def _safe_ack_cancel(
        self,
        stub: Any,
        job: ClaimedJob,
        *,
        reason: str,
    ) -> None:
        assert self._worker_id is not None
        try:
            ack = await stub.AckCancel(
                dispatcher_pb2.CancelAckRequest(
                    worker_id=self._worker_id,
                    job_id=job.job_id,
                    attempt_id=job.attempt_id,
                    reason=reason,
                ),
                metadata=self._metadata,
            )
            if ack.stale or not ack.accepted:
                _logger.warning(
                    "stale_attempt",
                    operation="ack_cancel",
                    job_id=job.job_id,
                    attempt_id=job.attempt_id,
                    status=str(ack.status),
                    reason=str(ack.reason),
                )
        except grpc.aio.AioRpcError as exc:
            _logger.warning(
                "ack_cancel_rpc_failed",
                job_id=job.job_id,
                attempt_id=job.attempt_id,
                code=str(exc.code()),
                details=exc.details(),
            )
