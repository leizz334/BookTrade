from fastapi import FastAPI
from src.config import Config
from fastapi.requests import Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.middleware.trustedhost import TrustedHostMiddleware
from time import perf_counter
from uuid import uuid4

from src.observability.telemetry import HTTP, emit, traced
import logging

logger = logging.getLogger("uvicorn.access")
logger.disabled = True


class MetricsTrustedHost(TrustedHostMiddleware):
    async def __call__(self, scope, receive, send):
        # Prometheus targets the replica IPs discovered via DNS. Only the
        # private scrape route bypasses host validation; Nginx blocks it.
        if scope["type"] == "http" and scope["path"] == "/metrics" and Config.METRICS_ENABLED:
            await self.app(scope, receive, send)
        else:
            await super().__call__(scope, receive, send)


def register_middleware(app: FastAPI):

    @app.middleware("http")
    async def custom_logging(request: Request, call_next):
        if request.url.path in ("/metrics", "/health/live", "/health/ready"):
            return await call_next(request)
        started = perf_counter()
        request_id = uuid4()
        method = request.method if request.method in {"GET", "POST", "PUT", "DELETE", "PATCH", "HEAD", "OPTIONS"} else "OTHER"
        status = 500
        with traced(request_id):
            try:
                response = await call_next(request)
                status = response.status_code
                response.headers["X-Request-ID"] = str(request_id)
                return response
            finally:
                route = getattr(request.scope.get("route"), "path", "unmatched")
                duration = perf_counter() - started
                HTTP.labels(route, method, str(status)).observe(duration)
                emit("http.request", request_id=request_id, route=route, method=method, status=status,
                     duration_ms=round(duration * 1000, 2))

    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_methods=["*"],
        allow_headers=["*"],
        allow_credentials=True,
    )

    app.add_middleware(
        MetricsTrustedHost,
        allowed_hosts=Config.API_TRUSTED_HOSTS,
    )
