# kiln-sdk

Async Python Client and Worker SDK for **Kiln**, a distributed job queue and DAG workflow engine on PostgreSQL 16.

## Installation (TestPyPI)

```bash
pip install --index-url https://test.pypi.org/simple/ --extra-index-url https://pypi.org/simple/ kiln-sdk==0.3.0
```

Or with `uv`:

```bash
uv pip install --default-index https://pypi.org/simple/ --extra-index-url https://test.pypi.org/simple/ kiln-sdk==0.3.0
```

## Quickstart

### Enqueue jobs and submit workflows (`Client`)

```python
import asyncio
from kiln_sdk import Client

async def main() -> None:
    async with Client(base_url="http://localhost:8000", api_key="kiln_...") as client:
        job = await client.enqueue(
            queue="emails",
            payload={"to": "user@example.com"},
            idempotency_key="welcome-user-123",
        )
        print("Enqueued job:", job.id)

asyncio.run(main())
```

### Execute jobs with retries and cooperative cancellation (`Worker`)

```python
import asyncio
from kiln_sdk import ClaimedJob, JobContext, Permanent, Retry, Worker

worker = Worker(
    addr="127.0.0.1:50051",
    api_key="kiln_...",
    queues=["emails"],
    concurrency=16,
)

@worker.handle("emails")
async def handle_email(ctx: JobContext, job: ClaimedJob) -> dict[str, str]:
    if "to" not in job.payload:
        raise Permanent("missing recipient")
    if job.payload.get("rate_limited"):
        raise Retry("upstream throttled", after=10)
    if ctx.cancelled.is_set():
        return {"aborted": str(ctx.cancel_reason)}
    return {"sent_to": str(job.payload["to"])}

asyncio.run(worker.run())
```

## Optional OpenTelemetry Propagation

`kiln-sdk` stays lightweight with zero OpenTelemetry exporter dependencies bundled. If your worker application installs `opentelemetry-api` / `opentelemetry-sdk`, `Worker` automatically extracts W3C `traceparent` / `tracestate` context from `job.payload_meta`, emits a `kiln.job.execute` (`CONSUMER`) span, and propagates trace headers on `Complete`, `Fail`, and `AckCancel` RPC calls.

## Maintainer Publishing (TestPyPI)

```bash
uv build --no-sources --clear sdk
UV_PUBLISH_TOKEN="<your-testpypi-token>" uv publish --publish-url https://test.pypi.org/legacy/ sdk/dist/*
```
