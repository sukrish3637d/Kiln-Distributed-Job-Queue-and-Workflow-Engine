from __future__ import annotations

import logging
import re
import sys
from collections.abc import MutableMapping
from typing import Any

import orjson
import structlog
from opentelemetry import trace

_SENSITIVE_KEY_PARTS = (
    "authorization",
    "api_key",
    "key_hash",
    "password",
    "token",
    "secret",
    "bearer",
)
_RAW_KEY_RE = re.compile(r"kiln_[0-9a-f]{12}_[0-9a-f]{48}")
_BEARER_RE = re.compile(r"(?i)\bbearer\s+\S+")
_HANDLER_ATTR = "_kiln_structlog_handler"


def _orjson_dumps(value: Any, **_kwargs: Any) -> str:
    return orjson.dumps(value, default=str).decode("utf-8")


def _scrub_string(value: str) -> str:
    scrubbed = _RAW_KEY_RE.sub("kiln_[REDACTED]", value)
    return _BEARER_RE.sub("Bearer [REDACTED]", scrubbed)


def _redact_value(value: Any, *, depth: int = 0) -> Any:
    if depth >= 6:
        return value
    if isinstance(value, str):
        return _scrub_string(value)
    if isinstance(value, dict):
        redacted: dict[Any, Any] = {}
        for k, v in value.items():
            key_lower = str(k).lower()
            if any(part in key_lower for part in _SENSITIVE_KEY_PARTS):
                redacted[k] = "[REDACTED]"
            else:
                redacted[k] = _redact_value(v, depth=depth + 1)
        return redacted
    if isinstance(value, list):
        return [_redact_value(item, depth=depth + 1) for item in value]
    if isinstance(value, tuple):
        return tuple(_redact_value(item, depth=depth + 1) for item in value)
    return value


def _add_service_processor(service: str) -> structlog.types.Processor:
    def _processor(
        _logger: Any,
        _method_name: str,
        event_dict: MutableMapping[str, Any],
    ) -> MutableMapping[str, Any]:
        event_dict.setdefault("service", service)
        return event_dict

    return _processor


def _add_otel_context(
    _logger: Any,
    _method_name: str,
    event_dict: MutableMapping[str, Any],
) -> MutableMapping[str, Any]:
    span = trace.get_current_span()
    if span is not None and span.is_recording():
        ctx = span.get_span_context()
        if ctx.is_valid:
            event_dict["trace_id"] = f"{ctx.trace_id:032x}"
            event_dict["span_id"] = f"{ctx.span_id:016x}"
    return event_dict


def _redact_sensitive_fields(
    _logger: Any,
    _method_name: str,
    event_dict: MutableMapping[str, Any],
) -> MutableMapping[str, Any]:
    for key in list(event_dict.keys()):
        key_lower = str(key).lower()
        if any(part in key_lower for part in _SENSITIVE_KEY_PARTS):
            event_dict[key] = "[REDACTED]"
        else:
            event_dict[key] = _redact_value(event_dict[key])
    return event_dict


def configure_logging(
    *,
    service: str,
    json_logs: bool = True,
    level: str = "INFO",
) -> None:
    """Configure structured JSON or console logging with OTel correlation and redaction."""
    numeric_level = getattr(logging, level.upper(), logging.INFO)
    if not isinstance(numeric_level, int):
        numeric_level = logging.INFO

    shared_processors: list[structlog.types.Processor] = [
        structlog.contextvars.merge_contextvars,
        structlog.stdlib.add_log_level,
        structlog.processors.TimeStamper(fmt="iso", utc=True, key="timestamp"),
        _add_service_processor(service),
        _add_otel_context,
        _redact_sensitive_fields,
        structlog.processors.StackInfoRenderer(),
        structlog.processors.format_exc_info,
    ]

    renderer: structlog.types.Processor = (
        structlog.processors.JSONRenderer(serializer=_orjson_dumps)
        if json_logs
        else structlog.dev.ConsoleRenderer()
    )

    structlog.configure(
        processors=[
            *shared_processors,
            structlog.stdlib.ProcessorFormatter.wrap_for_formatter,
        ],
        logger_factory=structlog.stdlib.LoggerFactory(),
        wrapper_class=structlog.stdlib.BoundLogger,
        cache_logger_on_first_use=False,
    )

    formatter = structlog.stdlib.ProcessorFormatter(
        foreign_pre_chain=shared_processors,
        processors=[
            structlog.stdlib.ProcessorFormatter.remove_processors_meta,
            renderer,
        ],
    )

    root_logger = logging.getLogger()
    root_logger.setLevel(numeric_level)

    for existing in list(root_logger.handlers):
        if getattr(existing, _HANDLER_ATTR, False):
            root_logger.removeHandler(existing)

    handler = logging.StreamHandler(sys.stdout)
    setattr(handler, _HANDLER_ATTR, True)
    handler.setFormatter(formatter)
    handler.setLevel(numeric_level)
    root_logger.addHandler(handler)


def bind_request_context(**kwargs: Any) -> None:
    """Bind key-value pairs into structlog contextvars for the current async task."""
    structlog.contextvars.bind_contextvars(**kwargs)


def clear_context() -> None:
    """Clear all structlog contextvars bound to the current async task."""
    structlog.contextvars.clear_contextvars()
