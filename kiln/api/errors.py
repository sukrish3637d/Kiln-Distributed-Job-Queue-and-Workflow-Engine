from fastapi import Request

from kiln.api.responses import OrjsonResponse


class ProblemDetailError(Exception):
    """RFC 9457 Problem Details exception."""

    def __init__(
        self,
        *,
        status_code: int,
        title: str,
        detail: str,
        error_type: str = "about:blank",
        instance: str | None = None,
        headers: dict[str, str] | None = None,
    ) -> None:
        self.status_code = status_code
        self.title = title
        self.detail = detail
        self.error_type = error_type
        self.instance = instance
        self.headers = headers
        super().__init__(detail)


async def problem_detail_handler(request: Request, exc: Exception) -> OrjsonResponse:
    """Serialize `ProblemDetailError` as RFC 9457 `application/problem+json`."""
    if not isinstance(exc, ProblemDetailError):
        raise exc

    content: dict[str, object] = {
        "type": exc.error_type,
        "title": exc.title,
        "status": exc.status_code,
        "detail": exc.detail,
        "instance": exc.instance if exc.instance is not None else str(request.url.path),
    }
    return OrjsonResponse(
        content=content,
        status_code=exc.status_code,
        headers=exc.headers,
        media_type="application/problem+json",
    )
