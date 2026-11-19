import asyncio
from urllib.parse import urlsplit
from uuid import uuid4

import httpx
import pytest
from sqlalchemy import text
from sqlalchemy.engine import make_url

from src import app
from src.config import Config
from src.db.main import async_engine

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
def run_api(identity):
    url = make_url(Config.DATABASE_URL)
    redis = urlsplit(Config.REDIS_URL)
    if (url.host, url.port, url.database, url.username) != (
        "127.0.0.1", 15432, "booktrade_test", "booktrade_test"
    ) or (redis.hostname, redis.port, redis.path, Config.REDIS_KEY_PREFIX) != (
        "127.0.0.1", 16379, "/15", "booktrade:test:"
    ):
        pytest.skip("BookTrade integration tests require the isolated .env.test")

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
                        for kind in ("a", "b", "c", "d"):
                            await connection.execute(
                                text("DELETE FROM users WHERE lower(btrim(email)) = :email"),
                                {"email": identity(kind)["email"]},
                            )
                finally:
                    await async_engine.dispose()

        asyncio.run(execute())

    return run
