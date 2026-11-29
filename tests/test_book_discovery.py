import asyncio
import socket
from datetime import UTC, datetime, timedelta
from uuid import uuid4

from sqlalchemy import text

from src.books.cache import book_detail_cache, cache_redis
from src.books.ranking import HEAT_LIMIT, bounds, ranking_key, record_view
from src.db import redis as auth_redis
from src.db.main import async_engine

from test_authorization import book_resources, sign_in
from test_book_cache import BOOKS, count_selects
from test_book_cache_resilience import redis_url_at

FAVORITES = "/api/v1/favorites"


def test_heat_window_utc_and_week_rolls_at_monday():
    sunday = datetime(2026, 11, 29, 23, 59, tzinfo=UTC)
    monday = sunday + timedelta(minutes=1)
    assert bounds("day", sunday)[1] == monday
    assert bounds("week", sunday)[1] == bounds("week", monday)[0] == monday
    assert bounds("week", monday)[1] == monday + timedelta(days=7)


def test_ranking_real_concurrency_duplicate_peer_budget_and_ttl(run_api):
    async def scenario(client):
        now = datetime.now(UTC)
        uid = uuid4()
        redis = book_detail_cache.redis
        replies = await asyncio.gather(*(record_view(uid, "fixture-peer-a", now=now) for _ in range(50)))
        assert sum(replies) == 1
        results = await asyncio.gather(*(record_view(uuid4(), "fixture-peer-a", now=now) for _ in range(40)))
        assert sum(results) == HEAT_LIMIT - 1
        assert sum(await asyncio.gather(*(record_view(uid, f"fixture-peer-{i}", now=now) for i in range(10)))) == 10
        assert await redis.zscore(ranking_key("day", now), str(uid)) == 11
        assert await redis.zscore(ranking_key("week", now), str(uid)) == 11
        assert await redis.zcard(ranking_key("day", now)) == HEAT_LIMIT
        for window in ("day", "week"):
            expires = int((bounds(window, now)[1] + timedelta(days=2)).timestamp())
            assert await redis.expiretime(ranking_key(window, now)) == expires
        next_monday = bounds("week", now)[1]
        assert await record_view(uid, "fixture-peer-a", now=next_monday) is False  # quota still in force
        assert await record_view(uid, "after-rollover", now=next_monday)
        assert await redis.zscore(ranking_key("week", next_monday), str(uid)) == 1
        assert await redis.zscore(ranking_key("day", next_monday), str(uid)) == 1
        assert await redis.zscore(ranking_key("week", now), str(uid)) == 11

    run_api(scenario)


def test_popular_filters_deleted_and_corrupt_candidates_and_loads_details_in_batch(run_api, identity):
    async def scenario(client):
        owner, headers = await sign_in(client, identity())
        async with book_resources(owner) as a, book_resources(owner) as b, book_resources(owner) as c:
            for book in (a, b, c):
                assert (await client.get(f"{BOOKS}/{book['book']}", headers={"X-Forwarded-For": "203.0.113.1"})).status_code == 200
                assert (await client.get(f"{BOOKS}/{book['book']}", headers={"X-Forwarded-For": "203.0.113.2"})).status_code == 200
            now = datetime.now(UTC)
            redis = book_detail_cache.redis
            key = ranking_key("day", now)
            assert await redis.zscore(key, str(b["book"])) == 1
            assert await record_view(b["book"], "second-peer", now=now)
            assert (await client.delete(f"{BOOKS}/{c['book']}", headers=headers)).status_code == 204
            await redis.zadd(key, {str(c["book"]): 100, "corrupt-member": 101})
            with count_selects() as queries:
                result = await client.get(f"{BOOKS}/popular?limit=2")
            assert result.status_code == 200, result.text
            assert result.json()["available"] is True
            assert [(item["book"]["uid"], item["score"]) for item in result.json()["items"]] == [
                (str(b["book"]), 2), (str(a["book"]), 1),
            ]
            assert len(queries) == 3  # books + fixed review and tag queries
            assert (await client.get(f"{BOOKS}/popular?window=week")).json()["items"] == result.json()["items"]

    run_api(scenario)


def test_favorites_concurrent_idempotency_permission_pagination_and_redis_loss(run_api, identity, monkeypatch):
    async def scenario(client):
        owner, own = await sign_in(client, identity())
        _, other = await sign_in(client, identity("b"))
        async with book_resources(owner) as a, book_resources(owner) as b:
            uid = a["book"]
            path = f"{FAVORITES}/{uid}"
            assert (await client.put(path)).status_code == 401
            assert (await client.put(f"{FAVORITES}/{uuid4()}", headers=own)).status_code == 404
            replies = await asyncio.gather(*(client.put(path, headers=own) for _ in range(16)))
            assert {reply.status_code for reply in replies} == {204}
            assert (await client.put(f"{FAVORITES}/{b['book']}", headers=own)).status_code == 204
            assert (await client.delete(path, headers=other)).status_code == 204
            assert (await client.get(f"{FAVORITES}/", headers=other)).json()["items"] == []
            pages = []
            for page in (1, 2):
                with count_selects() as selects:
                    response = await client.get(f"{FAVORITES}/?page={page}&page_size=1", headers=own)
                assert response.status_code == 200
                assert sum("book_favorites" in query for query in selects) == 1
                result = response.json()
                assert result["has_next"] == (page == 1)
                pages.append(result["items"][0]["book"]["uid"])
            assert set(pages) == {str(a["book"]), str(b["book"])}

            with socket.socket() as closed:
                closed.bind(("127.0.0.1", 0))
                async with cache_redis(redis_url_at(closed.getsockname()[1])) as offline:
                    with monkeypatch.context() as fault:
                        fault.setattr(book_detail_cache, "redis", offline)
                        assert (await client.get(f"{BOOKS}/popular")).json()["available"] is False
                        assert len((await client.get(f"{FAVORITES}/", headers=own)).json()["items"]) == 2
                        fault.setattr(auth_redis, "token_blocklist", offline)
                        assert (await client.get(f"{FAVORITES}/", headers=own)).status_code == 503
                        async with async_engine.connect() as conn:
                            assert await conn.scalar(text("SELECT count(*) FROM book_favorites WHERE user_uid=:id"),
                                                     {"id": owner}) == 2
            # Simulate replacement of auxiliary Redis state rather than flushing a shared database.
            rank_keys = [ranking_key(window, datetime.now(UTC)) for window in ("day", "week")]
            await book_detail_cache.redis.delete(*rank_keys)
            assert len((await client.get(f"{FAVORITES}/", headers=own)).json()["items"]) == 2
            assert all(reply.status_code == 204 for reply in await asyncio.gather(*(
                client.delete(path, headers=own) for _ in range(8)
            )))
            assert (await client.delete(f"{BOOKS}/{b['book']}", headers=own)).status_code == 204
            assert (await client.get(f"{FAVORITES}/", headers=own)).json()["items"] == []
            spec = (await client.get("/api/v1/openapi.json")).json()["paths"]
            assert {f"{BOOKS}/popular", f"{FAVORITES}/", f"{FAVORITES}/{{book_uid}}"} <= set(spec)

    run_api(scenario)
