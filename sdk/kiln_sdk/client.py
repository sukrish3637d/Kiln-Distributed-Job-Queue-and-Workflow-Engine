from datetime import datetime
from types import TracebackType
from typing import Any
from uuid import UUID

import httpx
import orjson
from pydantic import BaseModel, ConfigDict

from kiln_sdk.exceptions import KilnAPIError


class _UnsetType:
    pass


_UNSET = _UnsetType()


class EnqueuedJob(BaseModel):
    """Result of an enqueue request including idempotent replay status."""

    model_config = ConfigDict(frozen=True)

    job: dict[str, Any]
    replayed: bool


def _serialize_dt(value: datetime | str) -> str:
    return value.isoformat() if isinstance(value, datetime) else value


class Client:
    """Async HTTP control-plane client for the Kiln REST API."""

    def __init__(
        self,
        base_url: str,
        api_key: str,
        *,
        timeout_s: float = 30.0,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self._api_key = api_key
        self._client = httpx.AsyncClient(
            base_url=base_url.rstrip("/"),
            timeout=timeout_s,
            transport=transport,
        )

    async def __aenter__(self) -> "Client":
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        await self.close()

    async def close(self) -> None:
        """Close the underlying HTTPX client."""
        await self._client.aclose()

    async def _request(
        self,
        method: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        json_body: dict[str, Any] | None = None,
    ) -> httpx.Response:
        headers: dict[str, str] = {"Authorization": f"Bearer {self._api_key}"}
        content: bytes | None = None
        if json_body is not None:
            headers["Content-Type"] = "application/json"
            content = orjson.dumps(json_body)

        response = await self._client.request(
            method,
            path,
            params=params,
            headers=headers,
            content=content,
        )
        if response.status_code >= 400:
            self._raise_api_error(response)
        return response

    @staticmethod
    def _raise_api_error(response: httpx.Response) -> None:
        title = response.reason_phrase or f"HTTP {response.status_code}"
        detail = response.text or title
        problem_type: str | None = None

        if response.content:
            try:
                parsed = orjson.loads(response.content)
                if isinstance(parsed, dict):
                    if parsed.get("title") is not None:
                        title = str(parsed["title"])
                    if parsed.get("detail") is not None:
                        detail = str(parsed["detail"])
                    if parsed.get("type") is not None:
                        problem_type = str(parsed["type"])
            except (orjson.JSONDecodeError, ValueError):
                pass

        raise KilnAPIError(
            status_code=response.status_code,
            title=title,
            detail=detail,
            problem_type=problem_type,
        )

    @staticmethod
    def _json(response: httpx.Response) -> Any:
        if response.status_code == 204 or not response.content:
            return None
        return orjson.loads(response.content)

    async def enqueue(
        self,
        queue: str,
        payload: dict[str, Any],
        *,
        priority: int = 5,
        idempotency_key: str | None = None,
        run_at: datetime | str | None = None,
        max_attempts: int | None = None,
        timeout_s: int | None = None,
        retry_base_s: float | None = None,
        retry_cap_s: float | None = None,
    ) -> EnqueuedJob:
        """Enqueue a job, returning the persisted job payload and replay status."""
        body: dict[str, Any] = {
            "queue": queue,
            "payload": payload,
            "priority": priority,
        }
        if idempotency_key is not None:
            body["idempotency_key"] = idempotency_key
        if run_at is not None:
            body["run_at"] = _serialize_dt(run_at)
        if max_attempts is not None:
            body["max_attempts"] = max_attempts
        if timeout_s is not None:
            body["timeout_s"] = timeout_s
        if retry_base_s is not None:
            body["retry_base_s"] = retry_base_s
        if retry_cap_s is not None:
            body["retry_cap_s"] = retry_cap_s

        resp = await self._request("POST", "/v1/jobs", json_body=body)
        replayed = resp.headers.get("kiln-idempotent-replay", "").lower() == "true"
        data = self._json(resp)
        if not isinstance(data, dict):
            raise ValueError("Unexpected response format from POST /v1/jobs.")
        return EnqueuedJob(job=data, replayed=replayed)

    async def enqueue_batch(self, jobs: list[dict[str, Any]]) -> dict[str, Any]:
        """Bulk-enqueue up to 500 jobs via `POST /v1/jobs:batch`."""
        resp = await self._request("POST", "/v1/jobs:batch", json_body={"jobs": jobs})
        data = self._json(resp)
        if not isinstance(data, dict):
            raise ValueError("Unexpected response format from POST /v1/jobs:batch.")
        return data

    async def get_job(self, job_id: str | UUID) -> dict[str, Any]:
        """Fetch a single job and its execution attempts."""
        resp = await self._request("GET", f"/v1/jobs/{job_id}")
        data = self._json(resp)
        if not isinstance(data, dict):
            raise ValueError("Unexpected response format from GET /v1/jobs/{job_id}.")
        return data

    async def list_jobs(
        self,
        *,
        queue: str | None = None,
        status: str | None = None,
        created_after: datetime | str | None = None,
        created_before: datetime | str | None = None,
        limit: int = 50,
        cursor: str | None = None,
    ) -> dict[str, Any]:
        """List jobs with optional filters and cursor pagination."""
        params: dict[str, Any] = {"limit": limit}
        if queue is not None:
            params["queue"] = queue
        if status is not None:
            params["status"] = status
        if created_after is not None:
            params["created_after"] = _serialize_dt(created_after)
        if created_before is not None:
            params["created_before"] = _serialize_dt(created_before)
        if cursor is not None:
            params["cursor"] = cursor

        resp = await self._request("GET", "/v1/jobs", params=params)
        data = self._json(resp)
        if not isinstance(data, dict):
            raise ValueError("Unexpected response format from GET /v1/jobs.")
        return data

    async def cancel_job(self, job_id: str | UUID) -> dict[str, Any]:
        """Cancel a queued job or signal cooperative cancellation on a running job."""
        resp = await self._request("POST", f"/v1/jobs/{job_id}:cancel")
        data = self._json(resp)
        if not isinstance(data, dict):
            raise ValueError("Unexpected response format from POST /v1/jobs/{job_id}:cancel.")
        return data

    async def retry_job(self, job_id: str | UUID) -> dict[str, Any]:
        """Re-enqueue a dead job back to `pending`."""
        resp = await self._request("POST", f"/v1/jobs/{job_id}:retry")
        data = self._json(resp)
        if not isinstance(data, dict):
            raise ValueError("Unexpected response format from POST /v1/jobs/{job_id}:retry.")
        return data

    async def list_queues(self) -> list[dict[str, Any]]:
        """List all configured queues for the organization."""
        resp = await self._request("GET", "/v1/queues")
        data = self._json(resp)
        if not isinstance(data, list):
            raise ValueError("Unexpected response format from GET /v1/queues.")
        return [dict(item) for item in data]

    async def create_queue(
        self,
        name: str,
        *,
        max_concurrency: int | None = None,
        rate_limit_per_sec: float | None = None,
        default_timeout_s: int = 300,
        default_max_attempts: int = 3,
        paused: bool = False,
        retry_base_s: float = 2.0,
        retry_cap_s: float = 600.0,
    ) -> dict[str, Any]:
        """Create a queue configuration."""
        body: dict[str, Any] = {
            "name": name,
            "default_timeout_s": default_timeout_s,
            "default_max_attempts": default_max_attempts,
            "paused": paused,
            "retry_base_s": retry_base_s,
            "retry_cap_s": retry_cap_s,
        }
        if max_concurrency is not None:
            body["max_concurrency"] = max_concurrency
        if rate_limit_per_sec is not None:
            body["rate_limit_per_sec"] = rate_limit_per_sec

        resp = await self._request("POST", "/v1/queues", json_body=body)
        data = self._json(resp)
        if not isinstance(data, dict):
            raise ValueError("Unexpected response format from POST /v1/queues.")
        return data

    async def update_queue(
        self,
        name: str,
        *,
        max_concurrency: int | None | _UnsetType = _UNSET,
        rate_limit_per_sec: float | None | _UnsetType = _UNSET,
        default_timeout_s: int | _UnsetType = _UNSET,
        default_max_attempts: int | _UnsetType = _UNSET,
        paused: bool | _UnsetType = _UNSET,
        retry_base_s: float | _UnsetType = _UNSET,
        retry_cap_s: float | _UnsetType = _UNSET,
    ) -> dict[str, Any]:
        """Update queue settings; passing `None` explicitly sends JSON `null`."""
        body: dict[str, Any] = {}
        fields: tuple[tuple[str, Any], ...] = (
            ("max_concurrency", max_concurrency),
            ("rate_limit_per_sec", rate_limit_per_sec),
            ("default_timeout_s", default_timeout_s),
            ("default_max_attempts", default_max_attempts),
            ("paused", paused),
            ("retry_base_s", retry_base_s),
            ("retry_cap_s", retry_cap_s),
        )
        for key, value in fields:
            if not isinstance(value, _UnsetType):
                body[key] = value

        resp = await self._request("PATCH", f"/v1/queues/{name}", json_body=body)
        data = self._json(resp)
        if not isinstance(data, dict):
            raise ValueError("Unexpected response format from PATCH /v1/queues/{name}.")
        return data

    async def queue_stats(self, name: str) -> dict[str, Any]:
        """Fetch live depth and age stats for a queue."""
        resp = await self._request("GET", f"/v1/queues/{name}/stats")
        data = self._json(resp)
        if not isinstance(data, dict):
            raise ValueError("Unexpected response format from GET /v1/queues/{name}/stats.")
        return data

    async def list_dlq(
        self,
        *,
        queue: str | None = None,
        limit: int = 50,
        cursor: str | None = None,
    ) -> dict[str, Any]:
        """List active dead-letter entries."""
        params: dict[str, Any] = {"limit": limit}
        if queue is not None:
            params["queue"] = queue
        if cursor is not None:
            params["cursor"] = cursor

        resp = await self._request("GET", "/v1/dlq", params=params)
        data = self._json(resp)
        if not isinstance(data, dict):
            raise ValueError("Unexpected response format from GET /v1/dlq.")
        return data

    async def get_dlq(self, job_id: str | UUID) -> dict[str, Any]:
        """Inspect a dead-letter entry with full job and attempt details."""
        resp = await self._request("GET", f"/v1/dlq/{job_id}")
        data = self._json(resp)
        if not isinstance(data, dict):
            raise ValueError("Unexpected response format from GET /v1/dlq/{job_id}.")
        return data

    async def discard_dlq(self, job_id: str | UUID) -> dict[str, Any]:
        """Soft-discard an active dead-letter entry."""
        resp = await self._request("POST", f"/v1/dlq/{job_id}:discard")
        data = self._json(resp)
        if not isinstance(data, dict):
            raise ValueError("Unexpected response format from POST /v1/dlq/{job_id}:discard.")
        return data

    async def list_workers(self, *, limit: int = 100) -> list[dict[str, Any]]:
        """List registered workers for the organization."""
        resp = await self._request("GET", "/v1/workers", params={"limit": limit})
        data = self._json(resp)
        if not isinstance(data, list):
            raise ValueError("Unexpected response format from GET /v1/workers.")
        return [dict(item) for item in data]

    async def submit_workflow(self, definition: dict[str, Any]) -> dict[str, Any]:
        """Submit a DAG workflow definition."""
        resp = await self._request("POST", "/v1/workflows", json_body=definition)
        data = self._json(resp)
        if not isinstance(data, dict):
            raise ValueError("Unexpected response format from POST /v1/workflows.")
        return data

    async def get_workflow(self, workflow_id: str | UUID) -> dict[str, Any]:
        """Fetch a workflow and all its step states."""
        resp = await self._request("GET", f"/v1/workflows/{workflow_id}")
        data = self._json(resp)
        if not isinstance(data, dict):
            raise ValueError("Unexpected response format from GET /v1/workflows/{workflow_id}.")
        return data

    async def list_workflows(
        self,
        *,
        status: str | None = None,
        limit: int = 50,
        cursor: str | None = None,
    ) -> dict[str, Any]:
        """List workflows with optional status filtering and cursor pagination."""
        params: dict[str, Any] = {"limit": limit}
        if status is not None:
            params["status"] = status
        if cursor is not None:
            params["cursor"] = cursor

        resp = await self._request("GET", "/v1/workflows", params=params)
        data = self._json(resp)
        if not isinstance(data, dict):
            raise ValueError("Unexpected response format from GET /v1/workflows.")
        return data

    async def cancel_workflow(self, workflow_id: str | UUID) -> dict[str, Any]:
        """Cancel an active workflow and all queued/running steps."""
        resp = await self._request("POST", f"/v1/workflows/{workflow_id}:cancel")
        data = self._json(resp)
        if not isinstance(data, dict):
            raise ValueError(
                "Unexpected response format from POST /v1/workflows/{workflow_id}:cancel."
            )
        return data

    async def create_cron(
        self,
        name: str,
        queue: str,
        cron_expr: str,
        *,
        timezone: str = "UTC",
        payload: dict[str, Any] | None = None,
        priority: int = 5,
        max_attempts: int = 3,
        timeout_s: int = 300,
        retry_base_s: float | None = None,
        retry_cap_s: float | None = None,
        enabled: bool = True,
        misfire_policy: str = "fire_once",
    ) -> dict[str, Any]:
        """Create a scheduled cron job."""
        body: dict[str, Any] = {
            "name": name,
            "queue": queue,
            "cron_expr": cron_expr,
            "timezone": timezone,
            "payload": payload if payload is not None else {},
            "priority": priority,
            "max_attempts": max_attempts,
            "timeout_s": timeout_s,
            "enabled": enabled,
            "misfire_policy": misfire_policy,
        }
        if retry_base_s is not None:
            body["retry_base_s"] = retry_base_s
        if retry_cap_s is not None:
            body["retry_cap_s"] = retry_cap_s

        resp = await self._request("POST", "/v1/crons", json_body=body)
        data = self._json(resp)
        if not isinstance(data, dict):
            raise ValueError("Unexpected response format from POST /v1/crons.")
        return data

    async def get_cron(self, cron_id: str | UUID) -> dict[str, Any]:
        """Fetch a single cron schedule."""
        resp = await self._request("GET", f"/v1/crons/{cron_id}")
        data = self._json(resp)
        if not isinstance(data, dict):
            raise ValueError("Unexpected response format from GET /v1/crons/{cron_id}.")
        return data

    async def list_crons(
        self,
        *,
        enabled: bool | None = None,
        limit: int = 50,
        cursor: str | None = None,
    ) -> dict[str, Any]:
        """List cron schedules with optional enabled filter and cursor pagination."""
        params: dict[str, Any] = {"limit": limit}
        if enabled is not None:
            params["enabled"] = enabled
        if cursor is not None:
            params["cursor"] = cursor

        resp = await self._request("GET", "/v1/crons", params=params)
        data = self._json(resp)
        if not isinstance(data, dict):
            raise ValueError("Unexpected response format from GET /v1/crons.")
        return data

    async def update_cron(
        self,
        cron_id: str | UUID,
        *,
        name: str | _UnsetType = _UNSET,
        queue: str | _UnsetType = _UNSET,
        cron_expr: str | _UnsetType = _UNSET,
        timezone: str | _UnsetType = _UNSET,
        payload: dict[str, Any] | _UnsetType = _UNSET,
        priority: int | _UnsetType = _UNSET,
        max_attempts: int | _UnsetType = _UNSET,
        timeout_s: int | _UnsetType = _UNSET,
        retry_base_s: float | None | _UnsetType = _UNSET,
        retry_cap_s: float | None | _UnsetType = _UNSET,
        enabled: bool | _UnsetType = _UNSET,
        misfire_policy: str | _UnsetType = _UNSET,
    ) -> dict[str, Any]:
        """Update cron fields; passing `None` for nullable fields clears them."""
        body: dict[str, Any] = {}
        fields: tuple[tuple[str, Any], ...] = (
            ("name", name),
            ("queue", queue),
            ("cron_expr", cron_expr),
            ("timezone", timezone),
            ("payload", payload),
            ("priority", priority),
            ("max_attempts", max_attempts),
            ("timeout_s", timeout_s),
            ("retry_base_s", retry_base_s),
            ("retry_cap_s", retry_cap_s),
            ("enabled", enabled),
            ("misfire_policy", misfire_policy),
        )
        for key, value in fields:
            if not isinstance(value, _UnsetType):
                body[key] = value

        resp = await self._request("PATCH", f"/v1/crons/{cron_id}", json_body=body)
        data = self._json(resp)
        if not isinstance(data, dict):
            raise ValueError("Unexpected response format from PATCH /v1/crons/{cron_id}.")
        return data

    async def delete_cron(self, cron_id: str | UUID) -> None:
        """Delete a cron schedule."""
        await self._request("DELETE", f"/v1/crons/{cron_id}")
