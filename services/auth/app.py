"""FastAPI application factory for BookTrade BT3 Auth Service."""

from __future__ import annotations

from contextlib import asynccontextmanager

from fastapi import FastAPI, Response
from prometheus_client import CONTENT_TYPE_LATEST, Gauge, generate_latest
from redis.asyncio import Redis

from bt_common.errors import register_common_errors
from bt_common.health import create_health_router
from bt_common.http_client import READ_SUMMARY_TIMEOUT, InternalHTTPClient
from bt_common.resilience import BulkheadConfig, CircuitBreakerConfig
from bt_common.telemetry import register_common_middleware
from bt_common.tracing import shutdown_tracing

from .config import get_settings
from .db import dispose_engine, get_engine
from .internal_routes import internal_auth_router
from .routes import auth_router
from .security import get_redis

version = "v1"
version_prefix = f"/api/{version}"
_metrics_registered = False


def create_app(*, catalog_client: InternalHTTPClient | None = None) -> FastAPI:
    global _metrics_registered
    settings = get_settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        client = catalog_client or InternalHTTPClient(
            caller_service="auth",
            target_service="catalog",
            base_url=settings.CATALOG_INTERNAL_BASE_URL,
            internal_secret=lambda: get_settings().INTERNAL_SERVICE_SECRET,
            timeout=READ_SUMMARY_TIMEOUT,
            max_connections=12,
            max_keepalive_connections=6,
            circuit_breaker=CircuitBreakerConfig(failure_threshold=5, recovery_timeout=10.0, half_open_max_calls=2, success_threshold=2),
            bulkhead=BulkheadConfig(max_concurrent=8, acquire_timeout=0.05),
        )
        app.state.catalog_client = client
        try:
            yield
        finally:
            if catalog_client is None:
                await client.aclose()
            await get_redis().aclose()
            await dispose_engine()
            shutdown_tracing()

    app = FastAPI(
        title="BookTrade Auth Service",
        version=version,
        openapi_url=f"{version_prefix}/auth/openapi.json",
        docs_url=None,
        redoc_url=None,
        lifespan=lifespan,
    )
    register_common_errors(app)
    register_common_middleware(
        app,
        service_name="auth",
        allowed_hosts=settings.API_TRUSTED_HOSTS,
        metrics_enabled=settings.METRICS_ENABLED,
    )

    async def check_db() -> None:
        async with get_engine().connect() as conn:
            await conn.exec_driver_sql("SELECT 1")

    async def check_redis() -> bool:
        async with Redis.from_url(settings.REDIS_URL, socket_connect_timeout=0.3, socket_timeout=0.3) as client:
            return bool(await client.ping())

    app.include_router(auth_router, prefix=f"{version_prefix}/auth", tags=["auth"])
    app.include_router(internal_auth_router)
    app.include_router(create_health_router("auth", check_db=check_db, check_critical_redis=check_redis))

    if settings.METRICS_ENABLED and not _metrics_registered:
        _metrics_registered = True
        Gauge("bt3_auth_db_pool_checked_out", "Checked out connections in Auth API").set_function(
            lambda: get_engine().pool.checkedout()
        )
        Gauge("bt3_auth_db_pool_capacity", "Configured max connections in Auth API").set_function(
            lambda: get_settings().DB_POOL_SIZE + get_settings().DB_MAX_OVERFLOW
        )

    @app.get("/metrics", include_in_schema=False)
    async def metrics():
        if not get_settings().METRICS_ENABLED:
            return Response(status_code=404)
        return Response(generate_latest(), headers={"Content-Type": CONTENT_TYPE_LATEST, "Cache-Control": "no-store"})

    return app


def _default_app() -> FastAPI:
    return create_app()


# Instantiated lazily by Uvicorn factory (`services.auth.app:create_app --factory`).
