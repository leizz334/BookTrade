"""FastAPI application factory for BookTrade BT3 Catalog Service."""

from __future__ import annotations

from contextlib import asynccontextmanager

from fastapi import FastAPI, Response
from prometheus_client import CONTENT_TYPE_LATEST, Gauge, generate_latest
from redis.asyncio import Redis

from bt_common.errors import register_common_errors
from bt_common.health import create_health_router
from bt_common.http_client import (
    BARRIER_RPC_TIMEOUT,
    READ_SUMMARY_TIMEOUT,
    InternalHTTPClient,
)
from bt_common.resilience import BulkheadConfig, CircuitBreakerConfig
from bt_common.telemetry import register_common_middleware
from bt_common.tracing import shutdown_tracing

from .auth import get_critical_redis
from .cache import get_book_detail_cache
from .config import get_settings
from .db import dispose_engine, get_engine
from .internal_routes import internal_catalog_router
from .routes import analytics_router, book_router, favorite_router, review_router, tags_router

version = "v1"
version_prefix = f"/api/{version}"
_metrics_registered = False


def create_app(
    *,
    auth_client: InternalHTTPClient | None = None,
    trade_client: InternalHTTPClient | None = None,
) -> FastAPI:
    global _metrics_registered
    settings = get_settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        owned_auth = auth_client is None
        owned_trade = trade_client is None
        a_client = auth_client or InternalHTTPClient(
            caller_service="catalog",
            target_service="auth",
            base_url=settings.AUTH_INTERNAL_BASE_URL,
            internal_secret=lambda: get_settings().INTERNAL_SERVICE_SECRET,
            timeout=READ_SUMMARY_TIMEOUT,
            max_connections=12,
            max_keepalive_connections=6,
            circuit_breaker=CircuitBreakerConfig(failure_threshold=5, recovery_timeout=10.0, half_open_max_calls=2, success_threshold=2),
            bulkhead=BulkheadConfig(max_concurrent=8, acquire_timeout=0.05),
        )
        t_client = trade_client or InternalHTTPClient(
            caller_service="catalog",
            target_service="inventory",
            base_url=settings.TRADE_INTERNAL_BASE_URL,
            internal_secret=lambda: get_settings().INTERNAL_SERVICE_SECRET,
            timeout=BARRIER_RPC_TIMEOUT,
            max_connections=12,
            max_keepalive_connections=6,
            circuit_breaker=CircuitBreakerConfig(failure_threshold=5, recovery_timeout=10.0, half_open_max_calls=2, success_threshold=2),
            bulkhead=BulkheadConfig(max_concurrent=8, acquire_timeout=0.05),
        )
        app.state.auth_client = a_client
        app.state.trade_client = t_client
        try:
            yield
        finally:
            if owned_auth:
                await a_client.aclose()
            if owned_trade:
                await t_client.aclose()
            await get_critical_redis().aclose()
            await get_book_detail_cache().redis.aclose()
            await dispose_engine()
            shutdown_tracing()

    app = FastAPI(
        title="BookTrade Catalog Service",
        version=version,
        openapi_url=f"{version_prefix}/books/openapi.json",
        docs_url=None,
        redoc_url=None,
        lifespan=lifespan,
    )
    register_common_errors(app)
    register_common_middleware(
        app,
        service_name="catalog",
        allowed_hosts=settings.API_TRUSTED_HOSTS,
        metrics_enabled=settings.METRICS_ENABLED,
    )

    async def check_db() -> None:
        async with get_engine().connect() as conn:
            await conn.exec_driver_sql("SELECT 1")

    async def check_critical_redis() -> bool:
        # Readiness checks catalog_db + redis-critical, NOT disposable redis-cache.
        async with Redis.from_url(settings.REDIS_URL, socket_connect_timeout=0.3, socket_timeout=0.3) as client:
            return bool(await client.ping())

    app.include_router(book_router, prefix=f"{version_prefix}/books", tags=["books"])
    app.include_router(review_router, prefix=f"{version_prefix}/reviews", tags=["reviews"])
    app.include_router(tags_router, prefix=f"{version_prefix}/tags", tags=["tags"])
    app.include_router(favorite_router, prefix=f"{version_prefix}/favorites", tags=["favorites"])
    app.include_router(analytics_router, prefix=f"{version_prefix}/analytics", tags=["analytics"])
    app.include_router(internal_catalog_router)
    app.include_router(create_health_router("catalog", check_db=check_db, check_critical_redis=check_critical_redis))

    if settings.METRICS_ENABLED and not _metrics_registered:
        _metrics_registered = True
        Gauge("bt3_catalog_db_pool_checked_out", "Checked out connections in Catalog API").set_function(
            lambda: get_engine().pool.checkedout()
        )
        Gauge("bt3_catalog_db_pool_capacity", "Configured max connections in Catalog API").set_function(
            lambda: get_settings().DB_POOL_SIZE + get_settings().DB_MAX_OVERFLOW
        )
        Gauge("bt3_catalog_cache_origin_active", "Active cache origin loads in Catalog API").set_function(
            lambda: get_book_detail_cache().active_origin
        )

    @app.get("/metrics", include_in_schema=False)
    async def metrics():
        if not get_settings().METRICS_ENABLED:
            return Response(status_code=404)
        return Response(generate_latest(), headers={"Content-Type": CONTENT_TYPE_LATEST, "Cache-Control": "no-store"})

    return app
