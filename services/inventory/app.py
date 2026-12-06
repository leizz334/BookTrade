"""FastAPI application factory for BookTrade BT3 Inventory Service."""

from __future__ import annotations

from contextlib import asynccontextmanager

from fastapi import FastAPI, Response
from prometheus_client import CONTENT_TYPE_LATEST, Gauge, generate_latest
from redis.asyncio import Redis

from bt_common.errors import register_common_errors
from bt_common.health import create_health_router
from bt_common.http_client import READ_SUMMARY_TIMEOUT, RECOVERY_RPC_TIMEOUT, InternalHTTPClient
from bt_common.resilience import BulkheadConfig, CircuitBreakerConfig
from bt_common.telemetry import register_common_middleware
from bt_common.tracing import shutdown_tracing

from .auth import get_critical_redis
from .config import get_settings
from .db import dispose_engine, get_engine
from .flash.runtime import close_flash_redis
from .internal_routes import internal_inventory_router
from .routes import flash_router, listing_router

version = "v1"
version_prefix = f"/api/{version}"
_metrics_registered = False


def create_app(
    *,
    auth_client: InternalHTTPClient | None = None,
    catalog_client: InternalHTTPClient | None = None,
    order_client: InternalHTTPClient | None = None,
) -> FastAPI:
    global _metrics_registered
    settings = get_settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        owned_auth = auth_client is None
        owned_catalog = catalog_client is None
        owned_order = order_client is None
        a_client = auth_client or InternalHTTPClient(
            caller_service="inventory",
            target_service="auth",
            base_url=settings.AUTH_INTERNAL_BASE_URL,
            internal_secret=lambda: get_settings().INTERNAL_SERVICE_SECRET,
            timeout=READ_SUMMARY_TIMEOUT,
            max_connections=12,
            max_keepalive_connections=6,
            circuit_breaker=CircuitBreakerConfig(failure_threshold=5, recovery_timeout=10.0, half_open_max_calls=2, success_threshold=2),
            bulkhead=BulkheadConfig(max_concurrent=8, acquire_timeout=0.05),
        )
        c_client = catalog_client or InternalHTTPClient(
            caller_service="inventory",
            target_service="catalog",
            base_url=settings.CATALOG_INTERNAL_BASE_URL,
            internal_secret=lambda: get_settings().INTERNAL_SERVICE_SECRET,
            timeout=READ_SUMMARY_TIMEOUT,
            max_connections=12,
            max_keepalive_connections=6,
            circuit_breaker=CircuitBreakerConfig(failure_threshold=5, recovery_timeout=10.0, half_open_max_calls=2, success_threshold=2),
            bulkhead=BulkheadConfig(max_concurrent=8, acquire_timeout=0.05),
        )
        o_client = order_client or InternalHTTPClient(
            caller_service="inventory",
            target_service="order",
            base_url=settings.ORDER_INTERNAL_BASE_URL,
            internal_secret=lambda: get_settings().INTERNAL_SERVICE_SECRET,
            timeout=RECOVERY_RPC_TIMEOUT,
            max_connections=12,
            max_keepalive_connections=6,
            circuit_breaker=CircuitBreakerConfig(failure_threshold=5, recovery_timeout=10.0, half_open_max_calls=2, success_threshold=2),
            bulkhead=BulkheadConfig(max_concurrent=8, acquire_timeout=0.05),
        )
        app.state.auth_client = a_client
        app.state.catalog_client = c_client
        app.state.order_client = o_client
        try:
            yield
        finally:
            if owned_auth:
                await a_client.aclose()
            if owned_catalog:
                await c_client.aclose()
            if owned_order:
                await o_client.aclose()
            await close_flash_redis()
            await get_critical_redis().aclose()
            await dispose_engine()
            shutdown_tracing()

    app = FastAPI(
        title="BookTrade Inventory Service",
        version=version,
        openapi_url=f"{version_prefix}/listings/openapi.json",
        docs_url=None,
        redoc_url=None,
        lifespan=lifespan,
    )
    register_common_errors(app)
    register_common_middleware(
        app,
        service_name="inventory",
        allowed_hosts=settings.API_TRUSTED_HOSTS,
        metrics_enabled=settings.METRICS_ENABLED,
    )

    async def check_db() -> None:
        async with get_engine().connect() as conn:
            await conn.exec_driver_sql("SELECT 1")

    async def check_critical_redis() -> bool:
        async with Redis.from_url(settings.REDIS_URL, socket_connect_timeout=0.3, socket_timeout=0.3) as client:
            return bool(await client.ping())

    app.include_router(listing_router, prefix=f"{version_prefix}/listings", tags=["listings"])
    app.include_router(flash_router, prefix=f"{version_prefix}/flash-sales", tags=["flash-sales"])
    app.include_router(internal_inventory_router)
    app.include_router(create_health_router("inventory", check_db=check_db, check_critical_redis=check_critical_redis))

    if settings.METRICS_ENABLED and not _metrics_registered:
        _metrics_registered = True
        Gauge("bt3_inventory_db_pool_checked_out", "Checked out connections in Inventory API").set_function(
            lambda: get_engine().pool.checkedout()
        )
        Gauge("bt3_inventory_db_pool_capacity", "Configured max connections in Inventory API").set_function(
            lambda: get_settings().DB_POOL_SIZE + get_settings().DB_MAX_OVERFLOW
        )

    @app.get("/metrics", include_in_schema=False)
    async def metrics():
        if not get_settings().METRICS_ENABLED:
            return Response(status_code=404)
        return Response(generate_latest(), headers={"Content-Type": CONTENT_TYPE_LATEST, "Cache-Control": "no-store"})

    return app
