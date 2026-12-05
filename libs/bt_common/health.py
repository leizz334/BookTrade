"""Standard liveness and readiness router factory for BT3 services."""

import asyncio
from collections.abc import Awaitable, Callable

from fastapi import APIRouter, Response
from redis.exceptions import RedisError
from sqlalchemy.exc import SQLAlchemyError


def create_health_router(
    service_name: str,
    *,
    check_db: Callable[[], Awaitable[None]],
    check_critical_redis: Callable[[], Awaitable[bool]] | None = None,
) -> APIRouter:
    router = APIRouter(include_in_schema=False)

    async def _ready(response: Response) -> dict[str, str]:
        try:
            async with asyncio.timeout(1.0):
                await check_db()
                if check_critical_redis is not None:
                    if not await check_critical_redis():
                        raise RuntimeError("Critical Redis ping returned false")
                return {"status": "ready", "service": service_name}
        except (SQLAlchemyError, RedisError, OSError, TimeoutError, RuntimeError):
            response.status_code = 503
            return {"status": "unavailable", "service": service_name}

    @router.get("/health/live")
    async def live():
        return {"status": "live", "service": service_name}

    @router.get("/health/ready")
    async def ready(response: Response):
        return await _ready(response)

    @router.get("/internal/health/ready")
    async def internal_ready(response: Response):
        return await _ready(response)

    return router
