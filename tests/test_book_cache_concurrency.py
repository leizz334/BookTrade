import asyncio
from time import perf_counter
from uuid import uuid4

import pytest

from src.auth import routes
from src.books import cache as cache_module
from src.books.cache import book_detail_cache
from src.books.service import BookService

from test_authorization import book_resources, sign_in
from test_book_cache import BOOKS, count_selects


def test_invalid_uuid_never_reaches_cache_and_missing_uuid_is_negative_cached(run_api, monkeypatch):
    async def scenario(client):
        uid = uuid4()
        cache = book_detail_cache.redis
        seen = []
        redis_get = cache.get

        async def track_get(key):
            seen.append(key)
            return await redis_get(key)

        monkeypatch.setattr(cache, "get", track_get)
        with count_selects() as statements:
            invalid = await client.get(f"{BOOKS}/bad-uuid")
            assert invalid.status_code == 422 and not statements and seen == []
            first = await client.get(f"{BOOKS}/{uid}")
            reads = len(statements)
            assert first.status_code == 404 and reads == 1
            second = await client.get(f"{BOOKS}/{uid}")
            assert second.status_code == 404 and second.json() == first.json()
            assert len(statements) == reads
            key = book_detail_cache.key(uid)
            assert await cache.get(key) == b"null"
            assert 9 <= await cache.ttl(key) <= 10
            await cache.pexpire(key, 10)
            async with asyncio.timeout(2):
                while await cache.exists(key):
                    await asyncio.sleep(0.01)
            assert (await client.get(f"{BOOKS}/{uid}")).status_code == 404
            assert len(statements) == reads * 2

    run_api(scenario)


def test_hot_key_concurrent_requests_share_one_postgres_load(run_api, identity, monkeypatch):
    monkeypatch.setattr(routes.send_email, "delay", lambda *args: None)

    async def scenario(client):
        owner, _ = await sign_in(client, identity())
        async with book_resources(owner) as records:
            uid = records["book"]
            calls = []
            original = BookService.get_book

            async def slow_book(service, book_uid, session, *, for_update=False):
                calls.append(book_uid)
                await asyncio.sleep(0.04)
                return await original(service, book_uid, session, for_update=for_update)

            monkeypatch.setattr(BookService, "get_book", slow_book)
            responses = await asyncio.gather(*(client.get(f"{BOOKS}/{uid}") for _ in range(12)))
            assert all(response.status_code == 200 for response in responses)
            assert all(response.json() == responses[0].json() for response in responses)
            assert calls == [uid]

    run_api(scenario)


def test_contended_lock_times_out_and_bypasses_fill(run_api, identity, monkeypatch, caplog):
    monkeypatch.setattr(routes.send_email, "delay", lambda *args: None)

    async def scenario(client):
        owner, _ = await sign_in(client, identity())
        async with book_resources(owner) as records:
            uid = records["book"]
            redis = book_detail_cache.redis
            lock = f"{book_detail_cache.key(uid)}:fill"
            assert await redis.set(lock, "owned-by-other", nx=True, px=2000)
            start = perf_counter()
            with caplog.at_level("DEBUG", logger="src.books.cache"), count_selects() as statements:
                response = await client.get(f"{BOOKS}/{uid}")
            duration = perf_counter() - start
            assert response.status_code == 200 and 0.08 <= duration < 1
            assert any(getattr(record, "cache_event", None) == "lock_timeout" for record in caplog.records)
            assert len(statements) == 3
            assert await redis.get(book_detail_cache.key(uid)) is None
            assert await redis.get(lock) == b"owned-by-other"

    run_api(scenario)


@pytest.mark.parametrize("loader_fails", [False, True])
def test_old_holder_cannot_fill_or_release_a_reacquired_lock(run_api, identity, monkeypatch, loader_fails):
    monkeypatch.setattr(routes.send_email, "delay", lambda *args: None)

    async def scenario(client):
        owner, _ = await sign_in(client, identity())
        async with book_resources(owner) as records:
            uid = records["book"]
            ready, resume = asyncio.Event(), asyncio.Event()
            original = BookService.get_book

            async def paused(service, book_uid, session, *, for_update=False):
                result = await original(service, book_uid, session, for_update=for_update)
                ready.set()
                await resume.wait()
                if loader_fails:
                    raise RuntimeError("synthetic loader failure")
                return result

            monkeypatch.setattr(BookService, "get_book", paused)
            task = asyncio.create_task(client.get(f"{BOOKS}/{uid}"))
            redis = book_detail_cache.redis
            lock = f"{book_detail_cache.key(uid)}:fill"
            try:
                await asyncio.wait_for(ready.wait(), 5)
                assert await redis.get(lock) is not None
                await redis.pexpire(lock, 1)
                async with asyncio.timeout(2):
                    while await redis.exists(lock):
                        await asyncio.sleep(0.01)
                assert await redis.set(lock, "successor", nx=True, px=2000)
            finally:
                resume.set()
                response = await task
            assert response.status_code == (500 if loader_fails else 200)
            assert await redis.get(lock) == b"successor"
            assert await redis.get(book_detail_cache.key(uid)) is None

    run_api(scenario)


def test_jitter_changes_real_redis_ttl_for_different_keys(run_api, identity, monkeypatch):
    monkeypatch.setattr(routes.send_email, "delay", lambda *args: None)

    async def scenario(client):
        owner, _ = await sign_in(client, identity())
        async with book_resources(owner) as one, book_resources(owner) as two:
            jitter = iter((-15, 15))
            monkeypatch.setattr(cache_module, "randint", lambda minimum, maximum: next(jitter))
            for records, seconds in ((one, 105), (two, 135)):
                uid = records["book"]
                assert (await client.get(f"{BOOKS}/{uid}")).status_code == 200
                assert seconds - 1 <= await book_detail_cache.redis.ttl(book_detail_cache.key(uid)) <= seconds

    run_api(scenario)
