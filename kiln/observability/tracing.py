from __future__ import annotations

from typing import Any

from fastapi import FastAPI
from opentelemetry import context as otel_context
from opentelemetry import propagate, trace
from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
from opentelemetry.instrumentation import grpc as otel_grpc
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor, SimpleSpanProcessor, SpanExporter

_ACTIVE_PROVIDER: TracerProvider | None = None


def init_tracing(
    *,
    service_name: str,
    enabled: bool = False,
    otlp_endpoint: str = "http://localhost:4317",
    exporter: SpanExporter | None = None,
) -> TracerProvider | None:
    """Initialize OpenTelemetry tracing when enabled or given an injected test exporter."""
    global _ACTIVE_PROVIDER
    if not enabled and exporter is None:
        return None

    resource = Resource.create({"service.name": service_name})
    provider = TracerProvider(resource=resource)
    if exporter is not None:
        provider.add_span_processor(SimpleSpanProcessor(exporter))
    else:
        otlp_exporter = OTLPSpanExporter(endpoint=otlp_endpoint, insecure=True)
        provider.add_span_processor(BatchSpanProcessor(otlp_exporter))

    if isinstance(trace.get_tracer_provider(), trace.ProxyTracerProvider):
        trace.set_tracer_provider(provider)
    _ACTIVE_PROVIDER = provider
    return provider


def shutdown_tracing(provider: TracerProvider | None) -> None:
    """Flush pending spans and shut down `provider` cleanly."""
    global _ACTIVE_PROVIDER
    if provider is None:
        return
    try:
        provider.force_flush(timeout_millis=2000)
    finally:
        provider.shutdown()
        if _ACTIVE_PROVIDER is provider:
            _ACTIVE_PROVIDER = None


def get_tracer(
    instrumentation_name: str = "kiln",
    provider: TracerProvider | None = None,
) -> trace.Tracer:
    """Return a tracer bound to `provider`, the active Kiln provider, or the global provider."""
    target = provider if provider is not None else _ACTIVE_PROVIDER
    if target is not None:
        return target.get_tracer(instrumentation_name)
    return trace.get_tracer(instrumentation_name)


def inject_trace_meta(meta: dict[str, Any] | None = None) -> dict[str, Any]:
    """Copy `meta` and inject active W3C `traceparent`/`tracestate` headers if present."""
    copied: dict[str, Any] = dict(meta) if meta is not None else {}
    carrier: dict[str, str] = {}
    propagate.inject(carrier)
    for key in ("traceparent", "tracestate"):
        if key in carrier and carrier[key]:
            copied[key] = carrier[key]
    return copied


def extract_trace_context(meta: dict[str, Any] | None) -> otel_context.Context | None:
    """Extract a valid OpenTelemetry parent context from `payload_meta` if present."""
    if not meta:
        return None
    raw_tp = meta.get("traceparent")
    if not isinstance(raw_tp, str) or not raw_tp:
        return None
    carrier: dict[str, str] = {"traceparent": raw_tp}
    raw_ts = meta.get("tracestate")
    if isinstance(raw_ts, str) and raw_ts:
        carrier["tracestate"] = raw_ts
    ctx = propagate.extract(carrier)
    span_ctx = trace.get_current_span(ctx).get_span_context()
    if not span_ctx.is_valid:
        return None
    return ctx


def instrument_fastapi_app(app: FastAPI, provider: TracerProvider | None) -> None:
    """Instrument `app` with OpenTelemetry FastAPI middleware when tracing is active."""
    if provider is None:
        return
    FastAPIInstrumentor.instrument_app(
        app,
        tracer_provider=provider,
        excluded_urls="/healthz,/readyz,/metrics",
    )


def create_grpc_server_interceptors(provider: TracerProvider | None) -> list[Any]:
    """Build OpenTelemetry gRPC async server interceptors when tracing is active."""
    if provider is None:
        return []
    interceptor = otel_grpc.aio_server_interceptor(  # type: ignore[no-untyped-call]
        tracer_provider=provider,
    )
    return [interceptor]
