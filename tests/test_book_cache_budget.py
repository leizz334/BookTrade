import asyncio
import json
import socket
from collections import Counter
from math import ceil
from time import perf_counter
from uuid import uuid4

from sqlalchemy import text

from src.books.cache import book_detail_cache, cache_redis
from src.books.service import BookService
from src.config import Config
from src.db.main import async_engine

from test_authorization import book_resources, sign_in
from test_book_cache import BOOKS, count_selects
from test_book_cache_resilience import redis_url_at


def test_distinct_cache_misses_bound_postgres_under_redis_failure(run_api, monkeypatch, caplog):
    async def scenario(client):
        reached, release = asyncio.Event(), asyncio.Event()
        held = 0
        original = BookService.get_book

        async def occupy(self, uid, session, **kwargs):
            nonlocal held
            result = await original(self, uid, session, **kwargs)
            held += 1
            if held == 4:
                reached.set()
            await release.wait()
            return result

        monkeypatch.setattr(BookService, "get_book", occupy)
        monkeypatch.setattr(Config, "BOOK_DETAIL_ORIGIN_TIMEOUT_SECONDS", 4)
        async def timed():
            start = perf_counter()
            response = await client.get(f"{BOOKS}/{uuid4()}")
            return response, (perf_counter() - start) * 1000

        with socket.socket() as closed:
            closed.bind(("127.0.0.1", 0))
            async with cache_redis(redis_url_at(closed.getsockname()[1])) as unavailable:
                with monkeypatch.context() as fault, count_selects() as statements:
                    fault.setattr(book_detail_cache, "redis", unavailable)
                    started = [asyncio.create_task(timed()) for _ in range(4)]
                    try:
                        await asyncio.wait_for(reached.wait(), 2)
                        assert async_engine.pool.checkedout() == 4
                        rejected = await asyncio.gather(*(timed() for _ in range(24)))
                        assert all(response.status_code == 503 and response.headers["retry-after"] == "1"
                                   for response, _ in rejected)
                        assert async_engine.pool.checkedout() == 4
                        assert len(statements) == 4
                    finally:
                        release.set()
                        completed = await asyncio.gather(*started)
        observations = completed + rejected
        timings = sorted(duration for _, duration in observations)
        assert Counter(r.status_code for r, _ in observations) == {404: 4, 503: 24}
        assert book_detail_cache.active_origin == async_engine.pool.checkedout() == 0
        assert any(getattr(record, "cache_operation", None) == "read" for record in caplog.records)
        print("CACHE_MISS_BUDGET", json.dumps({"requests": 28, "peak_pg": 4, "selects": 4,
              "p95_ms": round(timings[ceil(len(timings) * .95) - 1], 2), "p99_ms": round(timings[-1], 2)}))

    run_api(scenario)


def test_query_deadline_releases_pool_and_redis_lease_without_negative_fill(run_api, identity, monkeypatch):
    async def scenario(client):
        owner, _ = await sign_in(client, identity())
        async with book_resources(owner) as records:
            uid = records["book"]
            original = BookService.get_book
            entered = asyncio.Event()

            async def slow(self, uid, session, **kwargs):
                entered.set()
                await session.exec(text("SELECT pg_sleep(3)"))

            with monkeypatch.context() as fault:
                fault.setattr(BookService, "get_book", slow)
                fault.setattr(Config, "BOOK_DETAIL_ORIGIN_TIMEOUT_SECONDS", .25)
                response = await asyncio.wait_for(client.get(f"{BOOKS}/{uid}"), 2)
            assert entered.is_set() and response.status_code == 503
            assert not await book_detail_cache.redis.exists(book_detail_cache.key(uid), book_detail_cache.lock_key(uid))
            assert book_detail_cache.active_origin == async_engine.pool.checkedout() == 0
            assert BookService.get_book is original
            assert (await client.get(f"{BOOKS}/{uid}")).status_code == 200

    run_api(scenario)
