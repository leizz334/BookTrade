"""Request correlation context, structured JSON logging, and low-cardinality Prometheus metrics."""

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
from prometheus_client import Counter, Histogram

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
    "Internal HTTPX RPC transport or timeout errors",
    ("caller", "target", "kind"),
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
    clean = {name: value for name, value in fields.items() if value is not None}
    payload = {
        "ts": datetime.now(UTC).isoformat(),
        "event": event,
        **({"service": service} if service else {}),
        **({"request_id": request_id_var.get()} if request_id_var.get() else {}),
        **({"trace_id": str(trace_id_var.get())} if trace_id_var.get() else {}),
        **({"traceparent": traceparent_var.get()} if traceparent_var.get() else {}),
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
        with request_context(incoming_req_id, incoming_tp) as req_uid:
            try:
                response = await call_next(request)
                status_code = response.status_code
                response.headers["X-Request-ID"] = str(req_uid)
                response.headers["X-Service-Name"] = service_name
                if incoming_tp:
                    response.headers.setdefault("traceparent", incoming_tp)
                return response
            finally:
                route = getattr(request.scope.get("route"), "path", "unmatched")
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
