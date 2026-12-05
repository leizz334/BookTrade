"""BT3 transition compatibility FastAPI application.

Serves un-migrated external routes during M1 Strangler Fig extraction while
exposing BT3 internal health and HMAC-protected internal endpoints.
"""

import os

from fastapi import APIRouter, FastAPI
from redis.asyncio import Redis

from bt_common.errors import register_common_errors
from bt_common.health import create_health_router
from bt_common.internal_auth import require_internal_service
from bt_common.telemetry import register_common_middleware
from src.analytics.routes import analytics_router
from src.auth.routes import auth_router
from src.books.routes import book_router
from src.config import Config
from src.db.main import async_engine
from src.errors import register_all_errors
from src.favorites.routes import favorite_router
from src.flash_sales.routes import flash_router
from src.listings.routes import listing_router
from src.observability.routes import router as metrics_router
from src.orders.routes import order_router
from src.reviews.routes import review_router
from src.tags.routes import tags_router

version = "v1"
version_prefix = f"/api/{version}"


def _internal_secret() -> str:
    return os.environ.get("INTERNAL_SERVICE_SECRET", "")


async def _check_db() -> None:
    async with async_engine.connect() as conn:
        await conn.exec_driver_sql("SELECT 1")


async def _check_redis() -> bool:
    async with Redis.from_url(Config.REDIS_URL, socket_connect_timeout=0.3, socket_timeout=0.3) as client:
        return bool(await client.ping())


def create_app() -> FastAPI:
    app = FastAPI(
        title="BookTrade BT3 Compat API",
        version=version,
        openapi_url=f"{version_prefix}/openapi.json",
        docs_url=f"{version_prefix}/docs",
        redoc_url=f"{version_prefix}/redoc",
    )
    register_common_errors(app)
    register_all_errors(app)
    register_common_middleware(
        app,
        service_name="compat",
        allowed_hosts=Config.API_TRUSTED_HOSTS,
        metrics_enabled=Config.METRICS_ENABLED,
    )

    internal_router = APIRouter(prefix="/internal/v1/compat", include_in_schema=False)

    @internal_router.get("/ping")
    async def internal_ping(caller: str = require_internal_service(_internal_secret)):
        return {"status": "ok", "service": "compat", "caller": caller}

    app.include_router(internal_router)
    app.include_router(book_router, prefix=f"{version_prefix}/books", tags=["books"])
    app.include_router(auth_router, prefix=f"{version_prefix}/auth", tags=["auth"])
    app.include_router(review_router, prefix=f"{version_prefix}/reviews", tags=["reviews"])
    app.include_router(tags_router, prefix=f"{version_prefix}/tags", tags=["tags"])
    app.include_router(listing_router, prefix=f"{version_prefix}/listings", tags=["listings"])
    app.include_router(order_router, prefix=f"{version_prefix}/orders", tags=["orders"])
    app.include_router(flash_router, prefix=f"{version_prefix}/flash-sales", tags=["flash sales"])
    app.include_router(favorite_router, prefix=f"{version_prefix}/favorites", tags=["favorites"])
    app.include_router(analytics_router, prefix=f"{version_prefix}/analytics", tags=["analytics"])
    app.include_router(create_health_router("compat", check_db=_check_db, check_critical_redis=_check_redis))
    app.include_router(metrics_router)
    return app


app = create_app()
