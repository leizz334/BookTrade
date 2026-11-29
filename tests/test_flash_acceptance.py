import asyncio
from collections import Counter
from contextlib import asynccontextmanager
from uuid import UUID, uuid4

from sqlalchemy import delete, text

from benchmarks.flash_load import burst
from src.auth.utils import issue_session_tokens
from src.config import Config
from src.db.main import async_engine
from src.db.models import User
from src.flash_sales.consumer import StreamConsumer
from src.flash_sales.runtime import GROUP, SaleKeys, redis_client

from test_authorization import sign_in
from test_flash_inventory import FLASH, flash_listing, sessions, stock, terms
from test_flash_recovery import reconcile, request_uid
from test_flash_stream import activate_activity, buy
from test_order_creation import ORDERS, place_order


@asynccontextmanager
async def buyer_tokens(count):
    run = uuid4().hex[:10]
    users = [User(uid=uuid4(), username=f"f{run}{index}", email=f"f{run}{index}@example.org",
                  first_name="Flash", last_name="Synthetic", password_hash="disabled-test-login",
                  role="user", is_verified=True) for index in range(count)]
    table = User.__table__
    try:
        async with async_engine.begin() as conn:
            for offset in range(0, len(users), 1000):
                await conn.execute(table.insert(), [dict(
                    uid=u.uid, username=u.username, email=u.email, first_name=u.first_name, last_name=u.last_name,
                    password_hash=u.password_hash, role=u.role, is_verified=u.is_verified,
                ) for u in users[offset:offset + 1000]])
        yield [issue_session_tokens(user)["access_token"] for user in users]
    finally:
        async with async_engine.begin() as conn:
            for offset in range(0, len(users), 1000):
                await conn.execute(delete(table).where(table.c.uid.in_([u.uid for u in users[offset:offset + 1000]])))


async def counts(activity):
    async with async_engine.connect() as conn:
        return tuple((await conn.execute(text("""
            SELECT count(*), count(DISTINCT o.buyer_uid), coalesce(sum(i.quantity), 0)
            FROM orders o JOIN order_items i ON i.order_uid=o.uid WHERE o.flash_activity_uid=:activity
        """), {"activity": activity})).one())


def test_ten_thousand_authenticated_requests_fill_exactly_one_hundred_slots(run_api, identity, flash_mode):
    async def scenario(client):
        seller, owner = await sign_in(client, identity())
        _, ordinary = await sign_in(client, identity("b"))
        async with buyer_tokens(10_000) as tokens, flash_listing(client, seller, owner, stock=112) as listing:
            activity, opened = await activate_activity(client, listing, owner, quota=100)
            assert opened.status_code == 200, opened.text
            keys = SaleKeys(activity, 1)
            async with redis_client() as redis:
                try:
                    anchor_headers = {"Authorization": f"Bearer {tokens[0]}"}
                    anchor = await buy(client, activity, anchor_headers, "anchor")
                    assert anchor.status_code == 202
                    (_, message), = await redis.xrange(keys.stream)
                    worker = StreamConsumer(redis, sessions, keys, "acceptance", min_idle_ms=0)

                    async def place_ordinary():
                        return await asyncio.gather(*(place_order(client, ordinary, listing, f"ordinary-{index}")
                                                      for index in range(15)))

                    async def repeat_anchor():
                        for batch in range(5):
                            responses = await asyncio.gather(*(buy(client, activity, anchor_headers, "anchor")
                                                               for _ in range(20)))
                            assert all(r.status_code in (200, 202) and request_uid(r) == request_uid(anchor)
                                       for r in responses), batch
                            alternatives = await asyncio.gather(*(buy(client, activity, anchor_headers, f"alternate-{batch}-{j}")
                                                                   for j in range(20)))
                            assert all(r.status_code == 409 and r.json().get("failure_code") == "buyer_limit"
                                       for r in alternatives)

                    result, ordinary_results, _ = await asyncio.gather(
                        burst(client, activity, 1, tokens[1:]), place_ordinary(), repeat_anchor(),
                    )
                    outcomes = Counter((code, payload.get("status"), payload.get("failure_code"))
                                       for code, payload in result)
                    assert outcomes == {(202, "QUEUED", None): 99, (409, "FAILED", "sold_out"): 9900}, outcomes
                    assert Counter(r.status_code for r in ordinary_results) == {201: 12, 409: 3}
                    assert await redis.xlen(keys.stream) == 100
                    assert await counts(activity) == (0, 0, 0)  # A 202 is not an order.
                    for _ in range(100):
                        await redis.xadd(keys.stream, message)
                    processed = 0
                    while batch := await worker.poll(count=32):
                        processed += batch
                    assert processed == 200
                    assert (await redis.xpending(keys.stream, GROUP))["pending"] == 0
                    assert await redis.hget(keys.ledger, "stock") == "0"
                    assert await counts(activity) == (100, 100, 100)
                    assert await stock(listing) == (0, 12, 100)
                    await reconcile(client, activity, owner)
                    closed = await client.post(f"{FLASH}/{activity}/close", headers=owner)
                    assert closed.status_code == 200 and closed.json()["status"] == "CLOSED"
                    await reconcile(client, activity, owner)
                    print("10000 distinct eligible buys; 100 queued, 9900 sold out; 100 same-key replays, 100 alternate-key attempts and 100 duplicate messages")
                    print("100 committed orders/unique buyers/units; 12 ordinary units; pending messages and PG differences zero")
                finally:
                    await redis.delete(keys.ledger, keys.stream)
    run_api(scenario)


def test_pg_control_same_business_rules_and_never_mixes_with_redis(run_api, identity, flash_mode, monkeypatch):
    async def scenario(client):
        seller, owner = await sign_in(client, identity())
        _, buyer = await sign_in(client, identity("b"))
        _, other = await sign_in(client, identity("c"))
        async with flash_listing(client, seller, owner, stock=3) as listing:
            data = {**await terms(listing, quota=1), "admission_mode": "PG_TEST"}
            with monkeypatch.context() as flag:
                flag.setattr(Config, "FLASH_SALE_TEST_MODE", False)
                assert (await client.post(f"{FLASH}/", headers=owner, json=data)).status_code == 404
            created = await client.post(f"{FLASH}/", headers=owner, json=data)
            assert created.status_code == 201, created.text
            activity = UUID(created.json()["uid"])
            activated = await client.post(f"{FLASH}/{activity}/activate", headers=owner)
            assert activated.status_code == 200
            async with redis_client() as redis:
                keys = SaleKeys(activity, 1)
                assert not await redis.exists(keys.ledger, keys.stream)
                assert (await buy(client, activity, buyer, "wrong-lane")).status_code == 409

            async def direct(headers, operation, **body):
                return await client.post(f"{FLASH}/{activity}/purchase/pg", headers={
                    **headers, "Idempotency-Key": operation, "X-Flash-Generation": "1",
                }, json=body)

            assert (await direct(owner, "self")).json()["failure_code"] == "self_purchase"
            assert (await direct(buyer, "price", expected_price_cents=1)).json()["failure_code"] == "price_changed"
            first, replay = await asyncio.gather(*(direct(buyer, "same") for _ in range(2)))
            assert first.status_code == replay.status_code == 200 and first.json() == replay.json()
            assert (await direct(buyer, "same", expected_price_cents=499)).status_code == 409
            assert (await direct(other, "too-late")).json()["failure_code"] == "sold_out"
            with monkeypatch.context() as flag:
                flag.setattr(Config, "FLASH_SALE_TEST_MODE", False)
                assert (await direct(other, "blocked")).status_code == 404
            order = await client.get(f"{ORDERS}/{first.json()['order_uid']}", headers=buyer)
            assert order.json()["item"]["total_cents"] == 499 and order.json()["item"]["quantity"] == 1
            assert (await client.post(f"{ORDERS}/{first.json()['order_uid']}/cancel", headers=buyer)).status_code == 200
            assert (await direct(buyer, "new-op")).json()["failure_code"] == "buyer_limit"
            assert (await direct(other, "now-available")).json()["status"] == "SUCCEEDED"
            assert await stock(listing) == (2, 0, 1)
            await reconcile(client, activity, owner)
    run_api(scenario)
