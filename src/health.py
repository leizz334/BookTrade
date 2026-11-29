"""Liveness is local; readiness requires PostgreSQL and critical Redis, not the disposable cache."""

import asyncio

from fastapi import APIRouter, Response
from redis.asyncio import Redis
from redis.exceptions import RedisError
from sqlalchemy.exc import SQLAlchemyError

from src.config import Config
from src.db.main import async_engine

health_router = APIRouter(prefix="/health", include_in_schema=False)


@health_router.get("/live")
async def live():
    return {"status": "live"}


@health_router.get("/ready")
async def ready(response: Response):
    try:
        async with asyncio.timeout(1):
            async with async_engine.connect() as conn:
                await conn.exec_driver_sql("SELECT 1")
            async with Redis.from_url(Config.REDIS_URL, socket_connect_timeout=.3, socket_timeout=.3) as critical:
                if await critical.ping():
                    return {"status": "ready"}
    except (SQLAlchemyError, RedisError, OSError, TimeoutError):
        pass
    response.status_code = 503
    return {"status": "unavailable"}
