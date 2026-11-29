"""Disposable Compose-only cross-process cache invalidation check. Run via exec -T web python -."""

import asyncio
from uuid import uuid4

from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import async_sessionmaker
from sqlmodel.ext.asyncio.session import AsyncSession

from src.books.cache import BookDetailCache
from src.books.invalidation import queue_invalidation
from src.config import Config
from src.db.main import async_engine
from src.db.models import OutboxEvent
from src.flash_sales.runtime import isolated_mode
from src.observability.telemetry import traced


async def run():
    if not isolated_mode() or Config.REDIS_URL != 'redis://redis-critical:6379/15':
        raise RuntimeError('Only the isolated Compose test stack may run this fixture')
    if Config.cache_redis_url != 'redis://redis-cache:6379/0':
        raise RuntimeError('Expected a separate cache Redis')
    sessions = async_sessionmaker(async_engine, class_=AsyncSession, expire_on_commit=False)
    event_id = None
    uid = uuid4()
    async with Redis.from_url(Config.cache_redis_url) as cache, Redis.from_url(Config.REDIS_URL) as critical:
        key = BookDetailCache(cache, Config.REDIS_KEY_PREFIX).key(uid)
        try:
            assert (await cache.config_get('maxmemory-policy'))['maxmemory-policy'] == 'allkeys-lru'
            assert (await critical.config_get('maxmemory-policy'))['maxmemory-policy'] == 'noeviction'
            assert (await critical.config_get('appendonly'))['appendonly'] == 'yes'
            await asyncio.gather(cache.set(key, 'stale-fixture', ex=60), critical.set(key, 'must-not-delete', ex=60))
            sample_trace = uuid4()
            with traced(sample_trace):
                async with sessions.begin() as session:
                    queue_invalidation(session, uid)
                    (event,) = session.new
                    event_id = event.event_id
            async with asyncio.timeout(25):
                while True:
                    async with sessions() as session:
                        event = await session.get_one(OutboxEvent, event_id)
                    if event.status == 'COMPLETED':
                        break
                    await asyncio.sleep(.25)
            assert await cache.get(key) is None and await critical.get(key) == b'must-not-delete'
            print(f'Dispatcher + Celery invalidated only disposable Redis; trace_id={sample_trace}; event_id={event_id}')
        finally:
            await asyncio.gather(cache.delete(key), critical.delete(key))
            if event_id is not None:
                async with sessions.begin() as session:
                    if event := await session.get(OutboxEvent, event_id):
                        await session.delete(event)
            await async_engine.dispose()


asyncio.run(run())
