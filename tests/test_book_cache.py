import asyncio
import json
from contextlib import contextmanager
from uuid import uuid4

import pytest
from sqlalchemy import event

from src.auth import routes
from src.db.main import async_engine

from test_authorization import API, book_resources, sign_in


BOOKS = f"{API}/books"


@contextmanager
def count_selects():
    statements = []

    def record(connection, cursor, statement, parameters, context, executemany):
        if statement.lstrip().upper().startswith("SELECT"):
            statements.append(statement)

    event.listen(async_engine.sync_engine, "before_cursor_execute", record)
    try:
        yield statements
    finally:
        event.remove(async_engine.sync_engine, "before_cursor_execute", record)


def test_public_detail_uses_redis_json_and_recovers_after_expiry(run_api, identity, monkeypatch, caplog):
    monkeypatch.setattr(routes.send_email, "delay", lambda *args: None)

    async def scenario(client):
        owner, _ = await sign_in(client, identity())
        async with book_resources(owner) as records:
            path = f"{BOOKS}/{records['book']}"
            with caplog.at_level("DEBUG", logger="src.books.cache"), count_selects() as statements:
                first = await client.get(path)
                assert first.status_code == 200
                source_selects = len(statements)
                assert source_selects > 0
                hit = await client.get(path)
                assert hit.status_code == 200 and hit.json() == first.json()
                assert len(statements) == source_selects

                from src.books.cache import book_detail_cache

                key = book_detail_cache.key(records["book"])
                assert ":cache:book-detail:v1:" in key
                raw = await book_detail_cache.redis.get(key)
                assert json.loads(raw) == first.json()
                assert 104 <= await book_detail_cache.redis.ttl(key) <= 135
                await book_detail_cache.redis.pexpire(key, 10)
                async with asyncio.timeout(2):
                    while await book_detail_cache.redis.exists(key):
                        await asyncio.sleep(0.01)
                expired = await client.get(path)
                assert expired.json() == first.json() and len(statements) == source_selects * 2
            assert sum(record.cache_event == "hit" for record in caplog.records if hasattr(record, "cache_event")) == 1
            assert sum(record.cache_event == "miss" for record in caplog.records if hasattr(record, "cache_event")) == 2
            assert sum(record.cache_event == "origin" for record in caplog.records if hasattr(record, "cache_event")) == 2

    run_api(scenario)
