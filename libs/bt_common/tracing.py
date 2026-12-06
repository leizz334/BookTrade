"""OpenTelemetry distributed tracing for BookTrade BT3 microservices (OTLP/HTTP, fail-open).

Design guarantees:
- Uses lightweight OTLP/HTTP protobuf exporter (no heavy grpcio binary overhead).
- Strictly fail-open: if otel-collector is stopped (observability profile off or degraded), export
  errors are silently counted in a low-cardinality counter and NEVER block or slow down transactions.
- Propagates W3C `traceparent` across FastAPI, HTTPX, RabbitMQ Outbox/Inbox, and Redis Stream,
  attaching OpenTelemetry Span Links (`FOLLOWS_FROM`) on async hops.
- Scrubs sensitive attribute keys (tokens, secrets, passwords, authorization headers, cookies).
"""

from __future__ import annotations

from collections.abc import Iterator, Mapping
from contextlib import contextmanager
import logging
import os
import re
import time
from typing import Any

from opentelemetry import context as otel_context
from opentelemetry import trace
from opentelemetry.trace import Link, Span, SpanKind, Status, StatusCode
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator
from prometheus_client import Counter

logger = logging.getLogger("booktrade.bt3.tracing")

_PROPAGATOR = TraceContextTextMapPropagator()
_UUID_SEGMENT_RE = re.compile(
    r"/[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}(?=/|$)"
)
_SENSITIVE_FRAGMENTS = (
    "password",
    "passwd",
    "secret",
    "token",
    "jwt",
    "authorization",
    "cookie",
    "private_key",
    "signature",
    "api_key",
)

BT3_OTEL_EXPORT_ERRORS = Counter(
    "bt3_otel_export_errors_total",
    "Fail-open OTLP trace export failures (never blocks business traffic)",
    ("service",),
)

_provider: Any | None = None
_initialized_service: str | None = None


def init_tracing(
    service_name: str,
    *,
    otlp_endpoint: str | None = None,
    enabled: bool | None = None,
) -> trace.Tracer:
    """Initialize process-wide OpenTelemetry TracerProvider once (idempotent, lazy SDK import)."""
    global _provider, _initialized_service
    if _provider is not None:
        return trace.get_tracer(f"booktrade.{service_name}")

    env_enabled = os.getenv("OTEL_TRACES_ENABLED", "true").strip().lower() not in ("0", "false", "no", "off")
    is_enabled = env_enabled if enabled is None else enabled
    if not is_enabled:
        return trace.get_tracer(f"booktrade.{service_name}")

    # Lazy-import SDK & OTLP/HTTP exporter so worker subprocesses that never initialize tracing
    # (e.g., Auth Celery child process) do not pay ~14 MiB for protobuf/requests/googleapis.
    from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
    from opentelemetry.sdk.resources import Resource
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import BatchSpanProcessor, SpanExporter, SpanExportResult

    class _FailOpenSpanExporter(SpanExporter):
        """Wraps OTLPSpanExporter so collector downtime never throws or spams logs."""

        def __init__(self, inner: SpanExporter, svc_name: str, *, log_interval_seconds: float = 120.0) -> None:
            self._inner = inner
            self._service_name = svc_name
            self._log_interval = log_interval_seconds
            self._last_warn = 0.0

        def export(self, spans) -> SpanExportResult:
            try:
                result = self._inner.export(spans)
                if result != SpanExportResult.SUCCESS:
                    self._record_failure("non_success_export")
                return SpanExportResult.SUCCESS
            except Exception as exc:
                self._record_failure(type(exc).__name__)
                return SpanExportResult.SUCCESS

        def _record_failure(self, reason: str) -> None:
            BT3_OTEL_EXPORT_ERRORS.labels(self._service_name).inc()
            now = time.monotonic()
            if now - self._last_warn >= self._log_interval:
                self._last_warn = now
                logger.warning(
                    "OTLP trace export deferred for %s (%s); continuing fail-open", self._service_name, reason
                )

        def shutdown(self) -> None:
            try:
                self._inner.shutdown()
            except Exception:
                pass

        def force_flush(self, timeout_millis: int = 1500) -> bool:
            try:
                return bool(self._inner.force_flush(timeout_millis))
            except Exception:
                return False

    # Suppress noisy upstream urllib3 / opentelemetry exporter connection warnings when profile is off.
    logging.getLogger("opentelemetry.exporter.otlp.proto.http.trace_exporter").setLevel(logging.CRITICAL)

    resource = Resource.create(
        {
            "service.name": f"booktrade-{service_name}",
            "service.namespace": "booktrade-bt3",
        }
    )
    provider = TracerProvider(resource=resource)
    endpoint = (otlp_endpoint or os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")).strip()
    if endpoint:
        exporter = _FailOpenSpanExporter(
            OTLPSpanExporter(endpoint=endpoint, timeout=1.5),
            svc_name=service_name,
        )
        processor = BatchSpanProcessor(
            exporter,
            max_queue_size=512,
            schedule_delay_millis=2000,
            max_export_batch_size=128,
            export_timeout_millis=1500,
        )
        provider.add_span_processor(processor)

    trace.set_tracer_provider(provider)
    _provider = provider
    _initialized_service = service_name
    return trace.get_tracer(f"booktrade.{service_name}")


def shutdown_tracing() -> None:
    global _provider, _initialized_service
    provider, _provider = _provider, None
    _initialized_service = None
    if provider is not None:
        try:
            provider.force_flush(timeout_millis=1500)
        except Exception:
            pass
        try:
            provider.shutdown()
        except Exception:
            pass


def get_tracer(service_name: str | None = None) -> trace.Tracer:
    name = service_name or _initialized_service or "bt3"
    return trace.get_tracer(f"booktrade.{name}")


def normalize_path_template(path: str) -> str:
    """Replace UUID path segments with :id for low-cardinality span/route names."""
    return _UUID_SEGMENT_RE.sub("/:id", path)


def is_sensitive_key(key: str) -> bool:
    lowered = key.lower()
    return any(frag in lowered for frag in _SENSITIVE_FRAGMENTS)


def set_safe_attributes(span: Span, attributes: Mapping[str, Any] | None) -> None:
    if not attributes or not span.is_recording():
        return
    for key, value in attributes.items():
        if value is None or is_sensitive_key(key):
            continue
        if isinstance(value, (bool, int, float, str)):
            span.set_attribute(key, value)
        else:
            span.set_attribute(key, str(value))


def extract_trace_context(traceparent: str | None):
    if not traceparent:
        return None
    carrier = {"traceparent": traceparent.strip().lower()}
    return _PROPAGATOR.extract(carrier=carrier)


def span_link_from_traceparent(
    traceparent: str | None,
    *,
    link_kind: str = "async",
) -> list[Link]:
    if not traceparent:
        return []
    ctx = extract_trace_context(traceparent)
    if ctx is None:
        return []
    span_ctx = trace.get_current_span(ctx).get_span_context()
    if not span_ctx.is_valid:
        return []
    return [Link(span_ctx, attributes={"bt3.link_kind": link_kind})]


def current_traceparent() -> str | None:
    span = trace.get_current_span()
    span_ctx = span.get_span_context() if span is not None else None
    if span_ctx is None or not span_ctx.is_valid:
        return None
    carrier: dict[str, str] = {}
    _PROPAGATOR.inject(carrier=carrier)
    return carrier.get("traceparent")


def current_trace_id_hex() -> str | None:
    span = trace.get_current_span()
    span_ctx = span.get_span_context() if span is not None else None
    if span_ctx is None or not span_ctx.is_valid:
        return None
    return format(span_ctx.trace_id, "032x")


def annotate_current_span(**attributes: Any) -> None:
    span = trace.get_current_span()
    if span is not None and span.is_recording():
        set_safe_attributes(span, attributes)


@contextmanager
def start_span(
    name: str,
    *,
    service: str | None = None,
    kind: SpanKind = SpanKind.INTERNAL,
    parent_traceparent: str | None = None,
    link_traceparent: str | None = None,
    link_kind: str = "async",
    detached_parent: bool = False,
    attributes: Mapping[str, Any] | None = None,
) -> Iterator[Span]:
    """Start an OTel span with optional W3C parent propagation and/or explicit Span Link.

    - For synchronous RPCs: pass parent_traceparent (detached_parent=False).
    - For direct async hops (Outbox/Inbox/Stream): pass both parent_traceparent and link_traceparent
      so Jaeger renders ONE end-to-end trace while preserving the explicit FOLLOWS_FROM Span Link.
    - For delayed background recovery jobs: pass detached_parent=True + link_traceparent to start
      a fresh trace linked back to the originating trace via Span Link.
    """
    tracer = get_tracer(service)
    links = span_link_from_traceparent(link_traceparent, link_kind=link_kind)
    parent_ctx = None
    if detached_parent:
        parent_ctx = otel_context.Context()
    elif parent_traceparent:
        parent_ctx = extract_trace_context(parent_traceparent)

    with tracer.start_as_current_span(name, context=parent_ctx, kind=kind, links=links) as span:
        set_safe_attributes(span, attributes)
        try:
            yield span
        except Exception as exc:
            span.set_status(Status(StatusCode.ERROR, type(exc).__name__))
            span.record_exception(exc)
            raise
