"""Optional OpenTelemetry tracing without a hard dependency for offline tests."""
from __future__ import annotations

import os
from contextlib import nullcontext

_configured = False


def configure_tracing() -> None:
    global _configured
    endpoint=os.getenv("SENTINEL_OTEL_ENDPOINT")
    if _configured or not endpoint:
        return
    try:
        from opentelemetry import trace
        from opentelemetry.sdk.trace import TracerProvider
        from opentelemetry.sdk.resources import Resource
        from opentelemetry.sdk.trace.export import BatchSpanProcessor
        from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
    except ImportError as exc:
        raise RuntimeError("Install sentinel-data-platform[observability] for OTLP export") from exc
    provider=TracerProvider(resource=Resource.create({"service.name":"sentinel-data-platform"}))
    provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter(endpoint=endpoint,timeout=3)))
    trace.set_tracer_provider(provider)
    _configured=True


def span(name: str):
    try:
        from opentelemetry import trace
    except ImportError:
        return nullcontext()
    return trace.get_tracer("sentinel_platform").start_as_current_span(name)
