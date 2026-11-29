import asyncio
import json
import socket
from contextlib import AsyncExitStack
from datetime import UTC, datetime, timedelta
from math import ceil
from time import perf_counter
from uuid import UUID, uuid4

from src.analytics import uv
from src.books.cache import book_detail_cache, cache_redis
from src.books.prewarm import prewarm
from src.books.ranking import ranking_key
from src.config import Config

from test_authorization import book_resources, sign_in
from test_book_cache import BOOKS, count_selects
from test_book_cache_resilience import redis_url_at
from test_order_creation import ORDERS, order_listing, persisted_order_inventory, place_order

UV = "/api/v1/analytics/uv"


def test_uv_cookie_deduplicates_catalog_views_and_preserves_utc_windows(run_api, identity, monkeypatch):
    async def scenario(client):
        owner, regular = await sign_in(client, identity())
        _, admin = await sign_in(client, identity("b"), "admin")
        today = uv.today_utc()
        yesterday = today - timedelta(days=1)
        assert (await client.get(UV)).status_code == 401
        assert (await client.get(UV, headers=regular)).status_code == 403
        assert (await client.get(UV, headers=admin)).json()["available"] is False
        assert uv.COOKIE not in (await client.get(f"{BOOKS}/")).cookies
        assert not await book_detail_cache.redis.exists(uv.uv_key(today))
        monkeypatch.setattr(Config, "BOOK_UV_ENABLED", True)
        monkeypatch.setattr(Config, "BOOK_UV_COOKIE_SECURE", False)
        monkeypatch.setattr(uv, "today_utc", lambda: yesterday)
        async with book_resources(owner) as records:
            first = await client.get(f"{BOOKS}/")
            assert uv.COOKIE in first.cookies
            assert "HttpOnly" in first.headers["set-cookie"] and "SameSite=lax" in first.headers["set-cookie"]
            assert first.headers["cache-control"] == "private, no-store"
            for _ in range(4):
                revisit = await client.get(f"{BOOKS}/{records['book']}")
                assert revisit.status_code == 200 and "set-cookie" not in revisit.headers
            assert await book_detail_cache.redis.pfcount(uv.uv_key(yesterday)) == 1
            monkeypatch.setattr(uv, "today_utc", lambda: today)
            assert (await client.get(f"{BOOKS}/")).status_code == 200
            assert (await client.get(UV, headers=admin)).json() == {
                "day": today.isoformat(), "available": True, "estimate": 1,
            }
            assert (await client.get(f"{UV}?day={yesterday}", headers=admin)).json()["estimate"] == 1
            assert (await client.get(f"{UV}?day={today + timedelta(days=1)}", headers=admin)).status_code == 422
            assert (await client.get(f"{UV}?day={today - timedelta(days=8)}", headers=admin)).status_code == 422
            assert await book_detail_cache.redis.expiretime(uv.uv_key(today)) == uv.expiry(today)
            client.cookies.clear()
            client.cookies.set(uv.COOKIE, "unsigned-cookie")
            new = await client.get(f"{BOOKS}/")
            assert uv.COOKIE in new.cookies and new.cookies[uv.COOKIE] != "unsigned-cookie"
            assert (await client.get(f"{BOOKS}/{uuid4()}")).status_code == 404

    run_api(scenario)


def test_uv_real_hyperloglog_estimate_and_outage_do_not_break_orders(run_api, identity, monkeypatch):
    monkeypatch.setattr(Config, "BOOK_UV_ENABLED", True)

    async def scenario(client):
        seller, seller_headers = await sign_in(client, identity())
        _, buyer = await sign_in(client, identity("b"))
        _, admin = await sign_in(client, identity("c"), "admin")
        day = uv.today_utc()
        for start in range(1, 3001, 25):
            await asyncio.gather(*(uv.record_visit(day, UUID(int=i)) for i in range(start, start + 25)))
        count = (await client.get(UV, headers=admin)).json()["estimate"]
        assert abs(count - 3000) <= 150  # statistical tolerance, not a service promise
        print("HLL_SAMPLE", count)
        async with order_listing(client, seller, seller_headers, stock=3) as (book, listing):
            with socket.socket() as closed:
                closed.bind(("127.0.0.1", 0))
                async with cache_redis(redis_url_at(closed.getsockname()[1])) as offline:
                    with monkeypatch.context() as fault:
                        fault.setattr(book_detail_cache, "redis", offline)
                        assert (await client.get(UV, headers=admin)).json()["estimate"] is None
                        assert (await client.get(f"{BOOKS}/{book}")).status_code == 200
                        order = await place_order(client, buyer, listing, "uv-offline")
                        assert order.status_code == 201
                        assert (await client.post(f"{ORDERS}/{order.json()['uid']}/cancel", headers=buyer)).status_code == 200
                        assert await persisted_order_inventory(listing) == (3, 0, 0, 0)
        assert (await client.get(UV, headers=admin)).json()["estimate"] == count

    run_api(scenario)


def test_manual_prewarm_moves_first_hit_cost_but_adds_pg_work(run_api, identity):
    async def scenario(client):
        owner, _ = await sign_in(client, identity())
        async with AsyncExitStack() as stack:
            records = [await stack.enter_async_context(book_resources(owner)) for _ in range(3)]
            uids = [row["book"] for row in records]
            now = datetime.now(UTC)
            ranked = ranking_key("day", now)
            await book_detail_cache.redis.zadd(ranked, {str(uuid4()): 100, **{str(uid): 2 for uid in uids}})
            cold, hot, warming = [], [], []
            counts = {"cold_pg_selects": 0, "manual_warm_pg_selects": 0, "warm_request_pg_selects": 0}

            async def visits(target):
                for uid in uids:
                    start = perf_counter()
                    response = await client.get(f"{BOOKS}/{uid}")
                    target.append((perf_counter() - start) * 1000)
                    assert response.status_code == 200 and response.json()["uid"] == str(uid)

            for _ in range(4):
                await book_detail_cache.invalidate(*uids)
                with count_selects() as statements:
                    await visits(cold)
                counts["cold_pg_selects"] += len(statements)
                await book_detail_cache.invalidate(*uids)
                with count_selects() as statements:
                    start = perf_counter()
                    assert await prewarm(limit=3, now=now) == 3
                    warming.append((perf_counter() - start) * 1000)
                counts["manual_warm_pg_selects"] += len(statements)
                assert await book_detail_cache.redis.exists(*(book_detail_cache.key(uid) for uid in uids)) == 3
                with count_selects() as statements:
                    await visits(hot)
                counts["warm_request_pg_selects"] += len(statements)
            assert counts == {"cold_pg_selects": 36, "manual_warm_pg_selects": 40, "warm_request_pg_selects": 0}

            def p95(values):
                return round(sorted(values)[ceil(len(values) * .95) - 1], 3)

            print("PREWARM_SAMPLE", json.dumps({"requests_per_arm": len(hot), **counts,
                  "cold_p95_ms": p95(cold), "warm_request_p95_ms": p95(hot), "warm_job_p95_ms": p95(warming)}))

    run_api(scenario)
