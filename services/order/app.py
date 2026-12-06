"""FastAPI application factory for BookTrade BT3 Order Service."""

from __future__ import annotations

from contextlib import asynccontextmanager

from fastapi import FastAPI, Response
from prometheus_client import CONTENT_TYPE_LATEST, Gauge, generate_latest
from redis.asyncio import Redis

from bt_common.errors import register_common_errors
from bt_common.health import create_health_router
from bt_common.http_client import InternalHTTPClient, TimeoutProfile
from bt_common.resilience import BulkheadConfig, CircuitBreakerConfig
from bt_common.telemetry import register_common_middleware
from bt_common.tracing import shutdown_tracing

from .auth import get_critical_redis
from .config import get_settings
from .db import dispose_engine, get_engine
from .internal_routes import internal_order_router
from .routes import flash_order_router, order_router

version = "v1"
version_prefix = f"/api/{version}"
_metrics_registered = False


def create_app(*, inventory_client: InternalHTTPClient | None = None) -> FastAPI:
    global _metrics_registered
    settings = get_settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        owned_inv = inventory_client is None
        inv_client = inventory_client or InternalHTTPClient(
            caller_service="order",
            target_service="inventory",
            base_url=settings.INVENTORY_INTERNAL_BASE_URL,
            internal_secret=lambda: get_settings().INTERNAL_SERVICE_SECRET,
            timeout=TimeoutProfile(
                connect=settings.RESERVATION_RPC_CONNECT_TIMEOUT,
                read=settings.RESERVATION_RPC_READ_TIMEOUT,
                write=0.5,
                pool=0.4,
                total=2.0,
            ),
            max_connections=20,
            max_keepalive_connections=10,
            circuit_breaker=CircuitBreakerConfig(failure_threshold=5, recovery_timeout=10.0, half_open_max_calls=2, success_threshold=2),
            bulkhead=BulkheadConfig(max_concurrent=16, acquire_timeout=0.05),
        )
        app.state.inventory_client = inv_client
        try:
            yield
        finally:
            if owned_inv:
                await inv_client.aclose()
            await get_critical_redis().aclose()
            await dispose_engine()
            shutdown_tracing()

    app = FastAPI(
        title="BookTrade Order Service",
        version=version,
        openapi_url=f"{version_prefix}/orders/openapi.json",
        docs_url=None,
        redoc_url=None,
        lifespan=lifespan,
    )
    register_common_errors(app)
    register_common_middleware(
        app,
        service_name="order",
        allowed_hosts=settings.API_TRUSTED_HOSTS,
        metrics_enabled=settings.METRICS_ENABLED,
    )

    async def check_db() -> None:
        async with get_engine().connect() as conn:
            await conn.exec_driver_sql("SELECT 1")

    async def check_critical_redis() -> bool:
        async with Redis.from_url(settings.REDIS_URL, socket_connect_timeout=0.3, socket_timeout=0.3) as client:
            return bool(await client.ping())

    app.include_router(order_router, prefix=f"{version_prefix}/orders", tags=["orders"])
    app.include_router(flash_order_router, prefix=f"{version_prefix}/flash-sales", tags=["flash-sales"])
    app.include_router(internal_order_router)
    app.include_router(create_health_router("order", check_db=check_db, check_critical_redis=check_critical_redis))

    if settings.METRICS_ENABLED and not _metrics_registered:
        _metrics_registered = True
        Gauge("bt3_order_db_pool_checked_out", "Checked out connections in Order API").set_function(
            lambda: get_engine().pool.checkedout()
        )
        Gauge("bt3_order_db_pool_capacity", "Configured max connections in Order API").set_function(
            lambda: get_settings().DB_POOL_SIZE + get_settings().DB_MAX_OVERFLOW
        )

    @app.get("/metrics", include_in_schema=False)
    async def metrics():
        if not get_settings().METRICS_ENABLED:
            return Response(status_code=404)
        return Response(generate_latest(), headers={"Content-Type": CONTENT_TYPE_LATEST, "Cache-Control": "no-store"})

    return app
