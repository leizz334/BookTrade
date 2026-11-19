import asyncio
import json
import socket
from math import ceil
from statistics import median
from time import perf_counter
from unittest.mock import AsyncMock

from redis.exceptions import TimeoutError as RedisTimeout
from sqlalchemy import text

from src.auth import routes
from src.books.cache import book_detail_cache, cache_redis
from src.config import Config
from src.db import redis as auth_redis
from src.db.main import async_engine

from test_authorization import book_resources, sign_in
from test_book_cache import BOOKS, count_selects
from test_order_creation import ORDERS, order_listing, persisted_order_inventory, place_order


def redis_url_at(port):
    return Config.REDIS_URL.replace("127.0.0.1:16379", f"127.0.0.1:{port}", 1)


def test_unresponsive_cache_operation_has_a_request_side_deadline(run_api, identity, monkeypatch, caplog):
    monkeypatch.setattr(routes.send_email, "delay", lambda *args: None)

    async def stuck(_key):
        await asyncio.sleep(5)

    async def scenario(client):
        owner, _ = await sign_in(client, identity())
        async with book_resources(owner) as records:
            monkeypatch.setattr(book_detail_cache.redis, "get", stuck)
            with count_selects() as statements:
                response = await asyncio.wait_for(client.get(f"{BOOKS}/{records['book']}"), 0.75)
            assert response.status_code == 200 and len(statements) == 3
            assert any(getattr(record, "cache_operation", None) == "read" for record in caplog.records)

    run_api(scenario)


def test_real_redis_socket_timeout_disconnect_and_recovery(run_api, identity, monkeypatch, caplog):
    monkeypatch.setattr(routes.send_email, "delay", lambda *args: None)

    async def ignore_commands(reader, writer):
        try:
            await reader.read()
        finally:
            writer.close()
            await writer.wait_closed()

    async def close_connection(_reader, writer):
        writer.transport.abort()

    async def scenario(client):
        owner, _ = await sign_in(client, identity())
        async with book_resources(owner) as records:
            uid = records["book"]
            path = f"{BOOKS}/{uid}"
            healthy = book_detail_cache.redis
            key = book_detail_cache.key(uid)
            async with await asyncio.start_server(ignore_commands, "127.0.0.1", 0) as server:
                port = server.sockets[0].getsockname()[1]
                async with cache_redis(redis_url_at(port)) as stalled:
                    with monkeypatch.context() as injected:
                        injected.setattr(book_detail_cache, "redis", stalled)
                        with count_selects() as statements:
                            delayed = await asyncio.wait_for(client.get(path), 0.75)
                    assert delayed.status_code == 200 and len(statements) == 3

            async with await asyncio.start_server(close_connection, "127.0.0.1", 0) as server:
                port = server.sockets[0].getsockname()[1]
                async with cache_redis(redis_url_at(port)) as disconnected:
                    with monkeypatch.context() as injected:
                        injected.setattr(book_detail_cache, "redis", disconnected)
                        with count_selects() as statements:
                            refused = await asyncio.wait_for(client.get(path), 0.75)
                    assert refused.status_code == 200 and refused.json() == delayed.json()
                    assert len(statements) == 3

            errors = [record.getMessage() for record in caplog.records if getattr(record, "cache_event", None) == "redis_error"]
            assert any("TimeoutError" in message for message in errors)
            assert any("ConnectionError" in message for message in errors)
            assert all(str(uid) not in message and "redis://" not in message for message in errors)
            assert await healthy.get(key) is None
            with count_selects() as statements:
                assert (await client.get(path)).json() == delayed.json()
                assert len(statements) == 3 and await healthy.get(key) is not None
                assert (await client.get(path)).json() == delayed.json()
                assert len(statements) == 3

    run_api(scenario)


def test_failed_invalidation_preserves_committed_write_and_ttl_recovers(run_api, identity, monkeypatch, caplog):
    monkeypatch.setattr(routes.send_email, "delay", lambda *args: None)

    async def scenario(client):
        owner, headers = await sign_in(client, identity())
        async with book_resources(owner) as records:
            book = records["book"]
            path = f"{BOOKS}/{book}"
            redis = book_detail_cache.redis
            key = book_detail_cache.key(book)
            original = await client.get(path)
            with monkeypatch.context() as fault:
                fault.setattr(redis, "delete", AsyncMock(side_effect=RedisTimeout("synthetic sensitive string")))
                updated = await client.patch(path, headers=headers, json={"title": "Fresh after expiry"})
            assert updated.status_code == 200
            async with async_engine.connect() as connection:
                result = await connection.execute(text("SELECT title FROM books WHERE uid=:book"), records)
                assert result.scalar_one() == "Fresh after expiry"
            assert (await client.get(path)).json() == original.json()
            assert 0 < await redis.ttl(key) <= 135
            records_for_error = [
                item for item in caplog.records if getattr(item, "cache_operation", None) == "invalidate"
            ]
            assert len(records_for_error) == 1
            assert "synthetic sensitive string" not in records_for_error[0].getMessage()
            await redis.pexpire(key, 10)
            async with asyncio.timeout(2):
                while await redis.exists(key):
                    await asyncio.sleep(0.01)
            assert (await client.get(path)).json()["title"] == "Fresh after expiry"

    run_api(scenario)


def test_cache_outage_never_bypasses_auth_or_changes_order_inventory_rules(run_api, identity, monkeypatch):
    monkeypatch.setattr(routes.send_email, "delay", lambda *args: None)

    async def scenario(client):
        seller, seller_headers = await sign_in(client, identity())
        _, buyer_headers = await sign_in(client, identity("b"))
        async with order_listing(client, seller, seller_headers) as (book, listing):
            with socket.socket() as closed:
                closed.bind(("127.0.0.1", 0))
                async with cache_redis(redis_url_at(closed.getsockname()[1])) as unavailable:
                    with monkeypatch.context() as cache_fault:
                        cache_fault.setattr(book_detail_cache, "redis", unavailable)
                        assert (await client.get(f"{BOOKS}/{book}")).status_code == 200
                        assert (await place_order(client, {}, listing, "guest")).status_code == 401
                        placed = await place_order(client, buyer_headers, listing, "cache-outage", quantity=3)
                        assert placed.status_code == 201
                        assert await persisted_order_inventory(listing) == (7, 3, 1, 3)
                        target = f"{ORDERS}/{placed.json()['uid']}/cancel"
                        assert (await client.post(target, headers=seller_headers)).status_code == 403
                        assert (await client.post(target, headers=buyer_headers)).status_code == 200
                        assert await persisted_order_inventory(listing) == (10, 0, 0, 0)

                        cache_fault.setattr(auth_redis, "token_blocklist", unavailable)
                        assert (await client.get(f"{BOOKS}/{book}")).status_code == 200
                        protected = await place_order(client, buyer_headers, listing, "auth-outage")
                        assert protected.status_code == 503
                        assert protected.json()["error_code"] == "authentication_unavailable"
                        assert await persisted_order_inventory(listing) == (10, 0, 0, 0)

    run_api(scenario)


def test_benchmark_public_detail_bypass_hot_and_cold(run_api, identity, monkeypatch, caplog):
    monkeypatch.setattr(routes.send_email, "delay", lambda *args: None)
    samples = 30

    async def bypass(uid, load):
        return await book_detail_cache.load_origin(load)

    async def scenario(client):
        owner, _ = await sign_in(client, identity())
        async with book_resources(owner) as records:
            uid = records["book"]
            key = book_detail_cache.key(uid)
            path = f"{BOOKS}/{uid}"
            expected = (await client.get(path)).json()
            results = {}
            for mode in ("bypass", "hot", "cold"):
                timings = []
                with monkeypatch.context() as settings, caplog.at_level("DEBUG", logger="src.books.cache"):
                    if mode == "bypass":
                        settings.setattr(book_detail_cache, "get_or_load", bypass)
                    caplog.clear()
                    with count_selects() as statements:
                        for _ in range(samples):
                            if mode == "cold":
                                await book_detail_cache.redis.delete(key)
                            start = perf_counter()
                            response = await client.get(path)
                            timings.append((perf_counter() - start) * 1000)
                            assert response.status_code == 200 and response.json() == expected
                    events = [record for record in caplog.records if hasattr(record, "cache_event")]
                    origin = [record for record in events if record.cache_event == "origin"]
                    hits = sum(record.cache_event == "hit" for record in events)
                    assert all(record.cache_origin_ms >= 0 for record in origin)
                    results[mode] = {
                        "requests": samples,
                        "hits": hits,
                        "origin": len(origin),
                        "selects": len(statements),
                        "p50_ms": round(median(timings), 3),
                        "p95_ms": round(sorted(timings)[ceil(samples * 0.95) - 1], 3),
                    }
            for mode, count in (("bypass", samples), ("hot", 0), ("cold", samples)):
                assert results[mode]["origin"] == count
                assert results[mode]["selects"] == count * 3
                assert results[mode]["hits"] == (samples if mode == "hot" else 0)
            print("BOOK_DETAIL_CACHE_BENCHMARK", json.dumps(results, sort_keys=True))

    run_api(scenario)
