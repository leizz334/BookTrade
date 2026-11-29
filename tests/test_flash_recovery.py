import asyncio
from uuid import UUID, uuid4

from sqlalchemy import update
from sqlmodel import select

from src.db.models import FlashRequest, Order, OutboxEvent
from src.flash_sales import runtime
from src.flash_sales.consumer import StreamConsumer
from src.flash_sales.notifications import return_cancelled_stock
from src.flash_sales.runtime import GROUP, SaleKeys, decode, redis_client
from src.flash_sales.service import FlashSaleService
from src.outbox.service import Claim, consume

from test_authorization import sign_in
from test_flash_inventory import FLASH, flash_listing, sessions, stock
from test_flash_stream import activate_activity, buy, row
from test_order_creation import ORDERS


def request_uid(response):
    return UUID(response.json()["request_id"].split(".")[1])


async def query(client, response, headers):
    return (await client.get(f"{FLASH}/requests/{response.json()['request_id']}", headers=headers)).json()


async def reconcile(client, activity, headers):
    result = await client.get(f"{FLASH}/{activity}/reconciliation", headers=headers)
    assert result.status_code == 200 and set(result.json().values()) == {0}, result.text


def test_prepare_repair_result_authorization_and_single_failure_refund(run_api, identity, flash_mode, monkeypatch):
    async def scenario(client):
        seller, owner = await sign_in(client, identity())
        _, buyer = await sign_in(client, identity("b"))
        _, other = await sign_in(client, identity("c"))
        _, admin = await sign_in(client, identity("d"), "admin")
        async with flash_listing(client, seller, owner, stock=2) as listing:
            activity, opened = await activate_activity(client, listing, owner)
            assert opened.status_code == 200
            keys = SaleKeys(activity, 1)
            async with redis_client() as redis:
                try:
                    worker = StreamConsumer(redis, sessions, keys, "repair", min_idle_ms=0)
                    with monkeypatch.context() as fault:
                        bad = runtime.ADMIT.replace("'XADD', stream, '*'", "'XADD', stream, 'invalid-id'")
                        assert bad != runtime.ADMIT
                        fault.setattr(runtime, "ADMIT", bad)
                        prepared = await buy(client, activity, buyer, "enqueue-crash", expected_price_cents=1)
                    assert prepared.status_code == 503 and prepared.json()["status"] == "PROCESSING"
                    assert await redis.xlen(keys.stream) == 0
                    assert await redis.hget(keys.ledger, "stock") == "0"
                    assert (await query(client, prepared, buyer))["status"] == "PROCESSING"
                    assert (await query(client, prepared, other))["status"] == "UNKNOWN"
                    assert (await query(client, prepared, admin))["status"] == "PROCESSING"
                    assert await worker.poll() == 1
                    failure = await query(client, prepared, buyer)
                    assert failure["status"] == "FAILED" and failure["failure_code"] == "price_changed"
                    assert await redis.hget(keys.ledger, "stock") == "1"
                    _, fields = (await redis.xrange(keys.stream))[0]
                    for _ in range(2):
                        await redis.xadd(keys.stream, fields)
                    assert await worker.poll() == 2
                    assert await redis.hget(keys.ledger, "stock") == "1"
                    retry = await buy(client, activity, buyer, "eligible-again")
                    assert retry.status_code == 202
                    assert (await query(client, retry, buyer))["status"] == "QUEUED"
                    assert await worker.poll() == 1
                    assert (await query(client, retry, buyer))["status"] == "SUCCEEDED"
                    assert (await query(client, retry, other))["status"] == "UNKNOWN"
                    assert (await query(client, retry, admin))["order_uid"] == str(request_uid(retry))
                    await reconcile(client, activity, owner)
                finally:
                    await redis.delete(keys.ledger, keys.stream)
    run_api(scenario)


def test_rebuild_keeps_pg_outcomes_terminates_known_and_preserves_unknown(run_api, identity, flash_mode):
    async def scenario(client):
        seller, owner = await sign_in(client, identity())
        _, buyer = await sign_in(client, identity("b"))
        _, other = await sign_in(client, identity("c"))
        _, extra = await sign_in(client, identity("d"))
        async with flash_listing(client, seller, owner, stock=5) as listing:
            activity, opened = await activate_activity(client, listing, owner, quota=4)
            assert opened.status_code == 200
            one, two, three = (SaleKeys(activity, n) for n in (1, 2, 3))
            async with redis_client() as redis:
                try:
                    worker = StreamConsumer(redis, sessions, one, "old", min_idle_ms=0)
                    success = await buy(client, activity, buyer, "committed")
                    assert await worker.poll() == 1
                    known = await buy(client, activity, other, "stream-survives")
                    _, old_message = (await redis.xrange(one.stream))[-1]
                    await redis.delete(one.ledger)
                    unavailable = await buy(client, activity, extra, "must-pause")
                    assert unavailable.status_code == 503 and unavailable.json()["status"] == "UNKNOWN"
                    assert (await client.get(f"{FLASH}/{activity}")).json()["status"] == "PAUSED"
                    url = f"{FLASH}/{activity}/recover"
                    denied = await client.post(url, headers={**other, "X-Flash-Generation": "1"})
                    assert denied.status_code == 403
                    first = await client.post(url, headers={**owner, "X-Flash-Generation": "1"})
                    assert first.status_code == 200 and first.json()["generation"] == 2, first.text
                    assert (await client.post(url, headers={**owner, "X-Flash-Generation": "1"})).json() == first.json()
                    assert (await query(client, known, other))["failure_code"] == "generation_reset"
                    assert (await query(client, success, buyer))["status"] == "SUCCEEDED"
                    assert (await buy(client, activity, buyer, "second-after-reset", generation=2)).json()[
                        "failure_code"
                    ] == "buyer_limit"
                    assert await redis.hget(two.ledger, "stock") == "3"

                    stranded = await buy(client, activity, extra, "lost", generation=2)
                    assert stranded.status_code == 202
                    _, missing_message = (await redis.xrange(two.stream))[-1]
                    await redis.delete(two.ledger, two.stream)
                    recovered = await client.post(url, headers={**owner, "X-Flash-Generation": "2"})
                    assert recovered.status_code == 200 and recovered.json()["generation"] == 3, recovered.text
                    assert (await query(client, stranded, extra))["status"] == "UNKNOWN"
                    assert (await buy(client, activity, extra, "lost", generation=2)).json()["status"] == "UNKNOWN"
                    assert await redis.hget(three.ledger, "stock") == "3"
                    async with sessions.begin() as session:
                        rejected = await FlashSaleService().finalize(session, decode(missing_message["purchase"]))
                        assert rejected.failure_code == "stale_generation"
                        old = await FlashSaleService().finalize(session, decode(old_message["purchase"]))
                        assert old.failure_code == "generation_reset"
                    await return_cancelled_stock(sessions, {"activity_uid": str(activity), "generation": 1,
                                                           "order_uid": str(request_uid(success)), "quantity": 1})
                    assert await redis.hget(three.ledger, "stock") == "3"
                    assert await row(Order, request_uid(stranded)) is None
                    await reconcile(client, activity, owner)
                finally:
                    await redis.delete(*(key for keys in (one, two, three) for key in (keys.ledger, keys.stream)))
    run_api(scenario)


def test_compensation_races_order_and_close_races_cancellation(run_api, identity, flash_mode):
    async def scenario(client):
        seller, owner = await sign_in(client, identity())
        _, buyer = await sign_in(client, identity("b"))
        _, other = await sign_in(client, identity("c"))
        _, extra = await sign_in(client, identity("d"))
        async with flash_listing(client, seller, owner, stock=6) as listing:
            activity, opened = await activate_activity(client, listing, owner, quota=4)
            assert opened.status_code == 200
            keys = SaleKeys(activity, 1)
            async with redis_client() as redis:
                try:
                    worker = StreamConsumer(redis, sessions, keys, "race", min_idle_ms=0)
                    candidate = await buy(client, activity, buyer, "race")
                    _, fields = (await redis.xrange(keys.stream))[-1]

                    async def compensate():
                        async with sessions.begin() as session:
                            return await FlashSaleService().finalize(session, decode(fields["purchase"]),
                                                                     terminate="operator_terminated")

                    _, decided = await asyncio.gather(worker.poll(), compensate())
                    assert (await row(FlashRequest, request_uid(candidate))).status == decided.status
                    assert (await row(Order, request_uid(candidate)) is not None) == (decided.status == "SUCCEEDED")
                    assert await redis.hget(keys.ledger, "stock") == ("3" if decided.status == "SUCCEEDED" else "4")

                    cancelled = await buy(client, activity, other, "return-when-active")
                    assert await worker.poll() == 1
                    returned_url = f"{ORDERS}/{request_uid(cancelled)}/cancel"
                    assert (await client.post(returned_url, headers=other)).status_code == 200
                    async with sessions() as session:
                        event = (await session.exec(select(OutboxEvent).where(
                            OutboxEvent.event_type == "flash.stock.return",
                            OutboxEvent.payload["order_uid"].as_string() == str(request_uid(cancelled)),
                        ))).one()
                    claim = Claim(event.event_id, uuid4())
                    async with sessions.begin() as session:
                        await session.exec(update(OutboxEvent).where(OutboxEvent.event_id == claim.event_id)
                                           .values(claim_token=claim.token, attempts=1, status="DELIVERED"))
                    await consume(sessions, claim, external_handlers={"flash.stock.return": return_cancelled_stock})
                    assert (await row(OutboxEvent, event.event_id)).status == "COMPLETED"
                    await return_cancelled_stock(sessions, event.payload)
                    assert await redis.hget(keys.ledger, "stock") == ("3" if decided.status == "SUCCEEDED" else "4")
                    order_to_cancel = await buy(client, activity, extra, "cancel-at-close")
                    assert order_to_cancel.status_code == 202
                    assert await worker.poll() == 1
                    # Queue an operation known to Redis but not yet processed by PG.
                    queued = await buy(client, activity, other, "terminate-on-close", expected_price_cents=37)
                    # The buyer already used their limit. Redelivery comes from a distinct buyer in the success branch.
                    if decided.status == "FAILED":
                        queued = await buy(client, activity, buyer, "terminate-on-close", expected_price_cents=37)
                    closing = f"{FLASH}/{activity}/close"
                    closed, cancel, duplicate = await asyncio.gather(
                        client.post(closing, headers=owner),
                        client.post(f"{ORDERS}/{request_uid(order_to_cancel)}/cancel", headers=extra),
                        client.post(closing, headers=owner),
                    )
                    assert [r.status_code for r in (closed, cancel, duplicate)] == [200, 200, 200]
                    assert (await client.post(closing, headers=owner)).json()["status"] == "CLOSED"
                    if queued.status_code == 202:
                        assert (await query(client, queued, buyer))["failure_code"] == "activity_closed"
                        assert await worker.poll() == 1
                    assert (await redis.xpending(keys.stream, GROUP))["pending"] == 0
                    assert await stock(listing) == ((5, 0, 1) if decided.status == "SUCCEEDED" else (6, 0, 0))
                    await reconcile(client, activity, owner)
                finally:
                    await redis.delete(keys.ledger, keys.stream)
    run_api(scenario)


def test_close_resumes_after_redis_failure_and_terminates_unprocessed_work(run_api, identity, flash_mode, monkeypatch):
    async def scenario(client):
        seller, owner = await sign_in(client, identity())
        _, buyer = await sign_in(client, identity("b"))
        async with flash_listing(client, seller, owner, stock=2) as listing:
            activity, opened = await activate_activity(client, listing, owner)
            assert opened.status_code == 200
            keys = SaleKeys(activity, 1)
            async with redis_client() as redis:
                try:
                    queued = await buy(client, activity, buyer, "pending-close")
                    assert queued.status_code == 202
                    url = f"{FLASH}/{activity}/close"
                    with monkeypatch.context() as fault:
                        from redis.exceptions import ConnectionError as RedisConnectionError

                        async def offline(*args):
                            raise RedisConnectionError("simulated loss during Redis fence")

                        fault.setattr(SaleKeys, "fence", offline)
                        assert (await client.post(url, headers=owner)).status_code == 503
                    assert (await client.get(f"{FLASH}/{activity}")).json()["status"] == "CLOSING"
                    assert (await buy(client, activity, buyer, "pending-close")).json()["status"] == "UNKNOWN"
                    closed = await client.post(url, headers=owner)
                    assert closed.status_code == 200 and closed.json()["status"] == "CLOSED"
                    assert (await query(client, queued, buyer))["failure_code"] == "activity_closed"
                    assert await StreamConsumer(redis, sessions, keys, "late").poll() == 1
                    assert await row(Order, request_uid(queued)) is None
                    assert await stock(listing) == (2, 0, 0)
                    await reconcile(client, activity, owner)
                finally:
                    await redis.delete(keys.ledger, keys.stream)
    run_api(scenario)
