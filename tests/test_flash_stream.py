import asyncio
from uuid import UUID, uuid4

import pytest
from redis.exceptions import ConnectionError as RedisConnectionError

from src.config import Config
from src.db.models import FlashRequest, Order
from src.flash_sales.consumer import StreamConsumer
from src.flash_sales.inventory import lock_activity
from src.flash_sales.runtime import GROUP, SaleKeys, redis_client

from test_authorization import sign_in
from test_flash_inventory import FLASH, flash_listing, sessions, stock, terms


@pytest.fixture
def flash_mode(monkeypatch):
    monkeypatch.setattr(Config, "FLASH_SALE_TEST_MODE", True)
    monkeypatch.setattr(Config, "REDIS_KEY_PREFIX", f"booktrade:test:flash:pytest:{uuid4().hex}:")


async def buy(client, activity, headers, op, **data):
    return await client.post(f"{FLASH}/{activity}/purchase", headers={**headers, "Idempotency-Key": op}, json=data)


async def activate_activity(client, listing, headers, *, quota=1):
    created = await client.post(f"{FLASH}/", headers=headers, json=await terms(listing, quota=quota))
    assert created.status_code == 201, created.text
    activity = UUID(created.json()["uid"])
    return activity, await client.post(f"{FLASH}/{activity}/activate", headers=headers)


async def row(model, uid):
    async with sessions() as session:
        return await session.get(model, uid)


def test_lua_admission_is_atomic_and_replays_pg_result(run_api, identity, flash_mode, monkeypatch):
    async def scenario(client):
        seller, headers = await sign_in(client, identity())
        _, buyer = await sign_in(client, identity("b"))
        _, other = await sign_in(client, identity("c"))
        async with flash_listing(client, seller, headers, stock=3) as listing:
            activity, active = await activate_activity(client, listing, headers)
            assert active.status_code == 200, active.text
            keys = SaleKeys(activity, 1)
            async with redis_client() as redis:
                try:
                    with monkeypatch.context() as flag:
                        flag.setattr(Config, "FLASH_SALE_TEST_MODE", False)
                        assert (await buy(client, activity, buyer, "disabled")).status_code == 404
                    assert (await buy(client, activity, headers, "self")).json()["failure_code"] == "self_purchase"
                    replies = await asyncio.gather(*(buy(client, activity, buyer, "op") for _ in range(12)))
                    assert {reply.status_code for reply in replies} == {202}, [r.text for r in replies]
                    request, = {reply.json()["request_id"] for reply in replies}
                    request_uid = UUID(request.split(".")[1])
                    assert await redis.xlen(keys.stream) == 1 and await redis.hget(keys.ledger, "stock") == "0"
                    assert (await buy(client, activity, buyer, "op", expected_price_cents=499)).status_code == 409
                    assert (await buy(client, activity, buyer, "other-op")).json()["failure_code"] == "buyer_limit"
                    assert (await buy(client, activity, other, "sold-out")).json()["failure_code"] == "sold_out"
                    assert await row(FlashRequest, request_uid) is None
                    worker = StreamConsumer(redis, sessions, keys, "worker")
                    assert await worker.poll() == 1
                    assert (await redis.xpending(keys.stream, GROUP))["pending"] == 0
                    reply = await buy(client, activity, buyer, "op")
                    assert reply.status_code == 200 and reply.json()["status"] == "SUCCEEDED"
                    assert (await row(Order, request_uid)).flash_activity_uid == activity
                    assert await stock(listing) == (2, 0, 1)
                    _, message = (await redis.xrange(keys.stream))[0]
                    await redis.xadd(keys.stream, message)
                    assert await worker.poll() == 1
                    state = (await client.get(f"{FLASH}/{activity}")).json()
                    assert (state["available"], state["reserved"], state["sold"]) == (0, 1, 0)
                finally:
                    await redis.delete(keys.ledger, keys.stream)

    run_api(scenario)


def test_stream_reclaims_crashes_before_commit_and_before_ack(run_api, identity, flash_mode, monkeypatch):
    async def scenario(client):
        seller, headers = await sign_in(client, identity())
        _, buyer = await sign_in(client, identity("b"))
        _, other = await sign_in(client, identity("c"))
        async with flash_listing(client, seller, headers, stock=3) as listing:
            activity, active = await activate_activity(client, listing, headers, quota=2)
            assert active.status_code == 200, active.text
            keys = SaleKeys(activity, 1)
            async with redis_client() as redis:
                try:
                    reply = await buy(client, activity, buyer, "test-crash")
                    assert reply.status_code == 202, reply.text
                    uid = UUID(reply.json()["request_id"].split(".")[1])
                    worker = StreamConsumer(redis, sessions, keys, "crasher", min_idle_ms=0)
                    finalize = worker.service.finalize

                    async def before_commit(*args, **kwargs):
                        await finalize(*args, **kwargs)
                        raise RuntimeError("crash before commit")

                    monkeypatch.setattr(worker.service, "finalize", before_commit)
                    with pytest.raises(RuntimeError, match="before commit"):
                        await worker.poll()
                    assert await row(Order, uid) is None and await row(FlashRequest, uid) is None
                    assert (await redis.xpending(keys.stream, GROUP))["pending"] == 1
                    recovery = StreamConsumer(redis, sessions, keys, "recovery", min_idle_ms=0)
                    with monkeypatch.context() as fault:
                        async def before_ack(*args):
                            raise RedisConnectionError("crash after commit before ack")
                        fault.setattr(SaleKeys, "finish", before_ack)
                        with pytest.raises(RedisConnectionError):
                            await recovery.poll()
                    assert (await row(FlashRequest, uid)).status == "SUCCEEDED"
                    assert (await redis.xpending(keys.stream, GROUP))["pending"] == 1
                    assert await recovery.poll() == 1
                    assert (await redis.xpending(keys.stream, GROUP))["pending"] == 0
                    reply = await buy(client, activity, other, "stale")
                    assert reply.status_code == 202
                    stale = UUID(reply.json()["request_id"].split(".")[1])
                    async with sessions.begin() as session:
                        record = await lock_activity(session, activity)
                        record.generation += 1
                    assert await recovery.poll() == 1
                    assert await row(Order, stale) is None
                    assert (await row(FlashRequest, stale)).failure_code == "stale_generation"
                    assert (await redis.xpending(keys.stream, GROUP))["pending"] == 0
                finally:
                    await redis.delete(keys.ledger, keys.stream)

    run_api(scenario)
