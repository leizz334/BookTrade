"""Request correlation context, OpenTelemetry middleware, structured JSON logging,
and low-cardinality Prometheus metrics.

Strict invariants:
- NEVER place high-cardinality identifiers (user_id, order_id, reservation_id, raw paths) in Prometheus labels.
- NEVER log or attach JWTs, passwords, private keys, Authorization headers, or cookies.
"""

from __future__ import annotations

from contextlib import contextmanager
from contextvars import ContextVar
from datetime import UTC, datetime
import json
import logging
import re
from time import perf_counter
from uuid import UUID, uuid4

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.middleware.trustedhost import TrustedHostMiddleware
from fastapi.requests import Request
from opentelemetry.trace import SpanKind, Status, StatusCode
from prometheus_client import Counter, Gauge, Histogram

from .tracing import (
    current_trace_id_hex,
    current_traceparent,
    init_tracing,
    is_sensitive_key,
    normalize_path_template,
    set_safe_attributes,
    start_span,
)

trace_id_var: ContextVar[UUID | None] = ContextVar("bt3_trace_id", default=None)
request_id_var: ContextVar[str | None] = ContextVar("bt3_request_id", default=None)
traceparent_var: ContextVar[str | None] = ContextVar("bt3_traceparent", default=None)

TRACEPARENT_RE = re.compile(r"^[0-9a-f]{2}-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}$")
VALID_METHODS = {"GET", "POST", "PUT", "DELETE", "PATCH", "HEAD", "OPTIONS"}

logger = logging.getLogger("booktrade.bt3.events")
logger.setLevel(logging.INFO)
logger.propagate = False
if not logger.handlers:
    logger.addHandler(logging.StreamHandler())

BT3_HTTP = Histogram(
    "bt3_http_request_seconds",
    "Application HTTP latency by service and route",
    ("service", "route", "method", "status"),
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10),
)
BT3_INTERNAL_RPC = Histogram(
    "bt3_internal_rpc_seconds",
    "Internal HTTPX RPC duration",
    ("caller", "target", "method", "status"),
    buckets=(0.002, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5),
)
BT3_INTERNAL_RPC_ERRORS = Counter(
    "bt3_internal_rpc_errors_total",
    "Internal HTTPX RPC transport, timeout, bulkhead, or circuit-open errors",
    ("caller", "target", "kind"),
)

# Business & reliable messaging metrics (strictly low-cardinality labels).
BT3_OUTBOX_PUBLISHED = Counter(
    "bt3_outbox_publish_total",
    "Outbox publish attempts by service, channel, and outcome",
    ("service", "channel", "outcome"),
)
BT3_OUTBOX_PENDING = Gauge(
    "bt3_outbox_pending",
    "Current count of PENDING/DELIVERED outbox rows",
    ("service", "channel"),
)
BT3_OUTBOX_OLDEST_AGE = Gauge(
    "bt3_outbox_oldest_age_seconds",
    "Age in seconds of the oldest unfinalized outbox row",
    ("service", "channel"),
)
BT3_INBOX_CONSUMED = Counter(
    "bt3_inbox_consumed_total",
    "Transactional Inbox deliveries by service, consumer, and outcome",
    ("service", "consumer", "outcome"),
)
BT3_RABBITMQ_QUEUE_MESSAGES = Gauge(
    "bt3_rabbitmq_queue_messages",
    "Current ready message depth of BT3 active RabbitMQ queues",
    ("queue",),
)
BT3_RABBITMQ_DLQ_MESSAGES = Gauge(
    "bt3_rabbitmq_dlq_messages",
    "Current message depth of BT3 RabbitMQ dead-letter queues",
    ("queue",),
)
BT3_FLASH_ADMISSIONS = Counter(
    "bt3_flash_admissions_total",
    "Flash-sale admission outcomes (HTTP 202 queued strictly separated from PG order commits)",
    ("outcome",),
)
BT3_ORDERS_CREATED = Counter(
    "bt3_orders_created_total",
    "Authoritative PG orders created or explicitly rejected by lane",
    ("lane", "outcome"),
)
BT3_ORDERS_SETTLED = Counter(
    "bt3_orders_settled_total",
    "Authoritative order settlement decisions by lane and outcome",
    ("lane", "outcome"),
)
BT3_ORDER_E2E_SECONDS = Histogram(
    "bt3_order_e2e_seconds",
    "End-to-end elapsed seconds from request acceptance to order creation or inventory settlement",
    ("lane", "stage"),
    buckets=(0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30, 60),
)


def safe_uuid(raw: str | UUID | None) -> UUID | None:
    try:
        return UUID(str(raw)) if raw else None
    except (ValueError, TypeError):
        return None


safe_id = safe_uuid


@contextmanager
def traced(value: str | UUID | None = None):
    token = trace_id_var.set(safe_uuid(value) or uuid4())
    try:
        yield trace_id_var.get()
    finally:
        trace_id_var.reset(token)


def safe_traceparent(raw: str | None) -> str | None:
    if raw and TRACEPARENT_RE.fullmatch(raw.strip().lower()):
        return raw.strip().lower()
    return None


@contextmanager
def request_context(
    request_id: str | UUID | None = None,
    traceparent: str | None = None,
):
    uid = safe_uuid(request_id) or uuid4()
    req_token = request_id_var.set(str(uid))
    trace_token = trace_id_var.set(uid)
    tp_token = traceparent_var.set(safe_traceparent(traceparent))
    try:
        yield uid
    finally:
        traceparent_var.reset(tp_token)
        trace_id_var.reset(trace_token)
        request_id_var.reset(req_token)


def emit(event: str, *, service: str | None = None, **fields) -> None:
    clean = {
        name: value
        for name, value in fields.items()
        if value is not None and not is_sensitive_key(name)
    }
    otel_tid = current_trace_id_hex()
    tp = current_traceparent() or traceparent_var.get()
    payload = {
        "ts": datetime.now(UTC).isoformat(),
        "event": event,
        **({"service": service} if service else {}),
        **({"request_id": request_id_var.get()} if request_id_var.get() else {}),
        **({"trace_id": otel_tid or str(trace_id_var.get())} if (otel_tid or trace_id_var.get()) else {}),
        **({"correlation_id": str(trace_id_var.get())} if trace_id_var.get() else {}),
        **({"traceparent": tp} if tp else {}),
        **clean,
    }
    logger.info(json.dumps(payload, default=str))


class ServiceTrustedHost(TrustedHostMiddleware):
    def __init__(self, app, *, allowed_hosts: list[str], metrics_enabled: bool = False):
        super().__init__(app, allowed_hosts=allowed_hosts)
        self.metrics_enabled = metrics_enabled

    async def __call__(self, scope, receive, send):
        if scope["type"] == "http":
            path = scope.get("path", "")
            # Internal service-to-service DNS names and Prometheus replica IP scrapes bypass
            # external host filtering; Nginx strictly blocks /internal/ and /metrics externally.
            if path.startswith("/internal/") or (path == "/metrics" and self.metrics_enabled):
                await self.app(scope, receive, send)
                return
        await super().__call__(scope, receive, send)


def register_common_middleware(
    app: FastAPI,
    *,
    service_name: str,
    allowed_hosts: list[str],
    metrics_enabled: bool = False,
) -> None:
    logging.getLogger("uvicorn.access").disabled = True
    init_tracing(service_name)

    @app.middleware("http")
    async def trace_and_observe(request: Request, call_next):
        path = request.url.path
        if path in ("/metrics", "/health/live", "/health/ready", "/internal/health/ready"):
            return await call_next(request)
        started = perf_counter()
        incoming_req_id = safe_uuid(request.headers.get("x-request-id"))
        incoming_tp = safe_traceparent(request.headers.get("traceparent"))
        method = request.method if request.method in VALID_METHODS else "OTHER"
        status_code = 500
        initial_name = f"{method} {normalize_path_template(path)}"
        with request_context(incoming_req_id, incoming_tp) as req_uid:
            with start_span(
                initial_name,
                service=service_name,
                kind=SpanKind.SERVER,
                parent_traceparent=incoming_tp,
                attributes={
                    "bt3.service": service_name,
                    "bt3.request_id": str(req_uid),
                    "http.request.method": method,
                },
            ) as span:
                active_tp = current_traceparent() or incoming_tp
                active_tid = current_trace_id_hex()
                tp_token = traceparent_var.set(active_tp)
                try:
                    response = await call_next(request)
                    status_code = response.status_code
                    response.headers["X-Request-ID"] = str(req_uid)
                    response.headers["X-Service-Name"] = service_name
                    if active_tp:
                        response.headers.setdefault("traceparent", active_tp)
                    if active_tid:
                        response.headers.setdefault("X-Trace-ID", active_tid)
                    return response
                finally:
                    traceparent_var.reset(tp_token)
                    route = getattr(request.scope.get("route"), "path", "unmatched")
                    if route != "unmatched":
                        span.update_name(f"{method} {route}")
                    set_safe_attributes(
                        span,
                        {
                            "http.route": route,
                            "http.response.status_code": status_code,
                        },
                    )
                    if status_code >= 500:
                        span.set_status(Status(StatusCode.ERROR, f"http_{status_code}"))
                    duration = perf_counter() - started
                    BT3_HTTP.labels(service_name, route, method, str(status_code)).observe(duration)
                    internal_headers_seen = None
                    if not path.startswith("/internal/"):
                        internal_headers_seen = any(
                            name.startswith("x-internal-") and bool(value.strip())
                            for name, value in request.headers.items()
                        )
                    emit(
                        "http.request",
                        service=service_name,
                        route=route,
                        method=method,
                        status=status_code,
                        duration_ms=round(duration * 1000, 2),
                        internal_headers_seen=internal_headers_seen,
                    )

    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_methods=["*"],
        allow_headers=["*"],
        allow_credentials=True,
    )
    app.add_middleware(
        ServiceTrustedHost,
        allowed_hosts=allowed_hosts,
        metrics_enabled=metrics_enabled,
    )
