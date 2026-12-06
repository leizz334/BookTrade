import asyncio
from urllib.parse import urlsplit
from uuid import uuid4

import httpx
import pytest
from sqlalchemy import delete, event, text
from sqlalchemy.engine import make_url
from sqlalchemy.orm import Session

PASSWORD = "synthetic-auth-check"


@pytest.fixture
def identity():
    key = uuid4().hex[:7]

    def user(kind="a"):
        return {
            "email": f"auth-{kind}{key}@example.org",
            "username": f"{kind}{key}",
            "first_name": "Auth",
            "last_name": "Test",
            "password": PASSWORD,
        }

    return user


@pytest.fixture
def run_api(identity, monkeypatch):
    from src import app
    from src.books.cache import book_detail_cache, cache_redis
    from src.config import Config
    from src.db import redis as redis_store
    from src.db.main import async_engine
    from src.db.models import OutboxEvent
    url = make_url(Config.DATABASE_URL)
    redis = urlsplit(Config.REDIS_URL)
    if (url.host, url.port, url.database, url.username) != (
        "127.0.0.1", 15432, "booktrade_test", "booktrade_test"
    ) or (redis.hostname, redis.port, redis.path, Config.REDIS_KEY_PREFIX) != (
        "127.0.0.1", 16379, "/15", "booktrade:test:"
    ):
        pytest.skip("BookTrade integration tests require the isolated .env.test")

    prefix = f"{Config.REDIS_KEY_PREFIX}auth:pytest:{uuid4()}:"
    monkeypatch.setattr(redis_store, "AUTH_KEY_PREFIX", prefix)
    monkeypatch.setattr(redis_store, "token_blocklist", redis_store.Redis.from_url(Config.REDIS_URL))

    cache_prefix = f"{Config.REDIS_KEY_PREFIX}pytest:{uuid4()}:"
    monkeypatch.setattr(book_detail_cache, "prefix", cache_prefix)
    monkeypatch.setattr(book_detail_cache, "redis", cache_redis(Config.REDIS_URL))

    captured = set()

    def capture_outbox(_session, instance):
        if isinstance(instance, OutboxEvent):
            captured.add(instance.event_id)

    def run(scenario):
        async def execute():
            async with async_engine.connect() as connection:
                actual = await connection.execute(text("SELECT current_database(), current_user"))
                assert tuple(actual.one()) == ("booktrade_test", "booktrade_test")
            transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)
            try:
                async with httpx.AsyncClient(transport=transport, base_url="http://localhost") as client:
                    await scenario(client)
            finally:
                try:
                    async with async_engine.begin() as connection:
                        if captured:
                            await connection.execute(delete(OutboxEvent).where(OutboxEvent.event_id.in_(captured)))
                        for kind in ("a", "b", "c", "d"):
                            await connection.execute(
                                text("DELETE FROM users WHERE lower(btrim(email)) = :email"),
                                {"email": identity(kind)["email"]},
                            )
                finally:
                    try:
                        keys = [key async for key in redis_store.token_blocklist.scan_iter(match=f"{prefix}*")]
                        if keys:
                            await redis_store.token_blocklist.delete(*keys)
                    finally:
                        try:
                            cache = book_detail_cache.redis
                            cache_keys = [key async for key in cache.scan_iter(match=f"{cache_prefix}*")]
                            if cache_keys:
                                await cache.delete(*cache_keys)
                        finally:
                            await redis_store.token_blocklist.aclose()
                            await book_detail_cache.redis.aclose()
                            await async_engine.dispose()

        event.listen(Session, "after_attach", capture_outbox)
        try:
            asyncio.run(execute())
        finally:
            event.remove(Session, "after_attach", capture_outbox)

    return run


@pytest.fixture
def flash_mode(monkeypatch):
    from src.config import Config

    monkeypatch.setattr(Config, "FLASH_SALE_TEST_MODE", True)
    monkeypatch.setattr(Config, "REDIS_KEY_PREFIX", f"booktrade:test:flash:pytest:{uuid4().hex}:")
