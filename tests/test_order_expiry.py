import asyncio
from unittest.mock import AsyncMock, MagicMock
from uuid import UUID

from sqlalchemy import text

from src.auth import routes
from src.celery_tasks import expire_orders
from src.db.main import async_engine
from src.orders.tasks import scan_expired_batch

from test_authorization import sign_in
from test_order_creation import ORDERS, order_listing, persisted_order_inventory, place_order
from test_order_payment import callback_payload, make_expired, paid_events, pay, payment_signing


async def require_isolated_expiry_scan():
    async with async_engine.connect() as connection:
        pending = await connection.execute(text("SELECT count(*) FROM orders WHERE status='PENDING_PAYMENT'"))
        assert pending.scalar_one() == 0, "Expiry tests require a test database without unrelated pending orders"


async def wait_for_listing_waiter(blocker):
    async with asyncio.timeout(15):
        async with async_engine.connect() as watcher:
            while True:
                found = await watcher.execute(text("""
                    SELECT EXISTS (
                        SELECT 1 FROM pg_locks WHERE NOT granted AND :blocker = ANY(pg_blocking_pids(pid))
                    )
                """), {"blocker": blocker})
                if found.scalar_one():
                    return
                await asyncio.sleep(0.05)


def test_batch_stops_after_limit_or_first_empty_scan():
    async def scenario():
        sessions = MagicMock()
        service = MagicMock(cancel_next_expired=AsyncMock(side_effect=[1.0, 2.0, None, 5.0]))
        first = await scan_expired_batch(sessions, 1, service)
        assert first == {"cancelled_count": 1, "max_delay_seconds": 1.0}
        rest = await scan_expired_batch(sessions, 3, service)
        assert rest == {"cancelled_count": 1, "max_delay_seconds": 2.0}
        assert service.cancel_next_expired.await_count == 3

    asyncio.run(scenario())


def test_expiry_preserves_paid_and_unexpired_orders_and_can_run_in_fresh_loops(
    run_api, identity, monkeypatch, payment_signing,
):
    monkeypatch.setattr(routes.send_email, "delay", lambda *args: None)

    async def scenario(client):
        await require_isolated_expiry_scan()
        seller, seller_headers = await sign_in(client, identity())
        _, headers = await sign_in(client, identity("b"))
        async with order_listing(client, seller, seller_headers) as (_, listing):
            placed = [
                await place_order(client, headers, listing, f"test-{index}", quantity=2)
                for index in range(4)
            ]
            assert all(response.status_code == 201 for response in placed)
            expired_one, expired_two, paid, live = [response.json() for response in placed]
            assert (await pay(client, callback_payload(paid, "paid-before-scan"))).status_code == 200
            await make_expired(paid["uid"])
            await make_expired(expired_one["uid"])
            await make_expired(expired_two["uid"])

            first = await asyncio.to_thread(expire_orders.run, batch_size=1)
            assert first["cancelled_count"] == 1 and first["max_delay_seconds"] >= 1.0
            assert await persisted_order_inventory(listing) == (4, 4, 2, 4)
            second = await asyncio.to_thread(expire_orders.run, batch_size=2)
            assert second["cancelled_count"] == 1 and second["max_delay_seconds"] >= 1.0
            assert await asyncio.to_thread(expire_orders.run, batch_size=2) == {
                "cancelled_count": 0, "max_delay_seconds": 0.0,
            }
            for order, status in (
                (expired_one, "CANCELLED"), (expired_two, "CANCELLED"),
                (paid, "PAID"), (live, "PENDING_PAYMENT"),
            ):
                detail = await client.get(f"{ORDERS}/{order['uid']}", headers=headers)
                assert detail.status_code == 200 and detail.json()["status"] == status
            assert await persisted_order_inventory(listing) == (6, 2, 1, 2)

    run_api(scenario)


def test_expiry_races_with_signed_callback_and_buyer_cancel_without_double_restock(
    run_api, identity, monkeypatch, payment_signing,
):
    monkeypatch.setattr(routes.send_email, "delay", lambda *args: None)

    async def scenario(client):
        await require_isolated_expiry_scan()
        seller, seller_headers = await sign_in(client, identity())
        _, headers = await sign_in(client, identity("b"))
        async with order_listing(client, seller, seller_headers) as (_, listing):
            placed = await place_order(client, headers, listing, "race-expiry", quantity=3)
            assert placed.status_code == 201
            order = placed.json()
            await make_expired(order["uid"])
            payment, buyer, first, second = await asyncio.gather(
                pay(client, callback_payload(order, "race-expiry")),
                client.post(f"{ORDERS}/{order['uid']}/cancel", headers=headers),
                asyncio.to_thread(expire_orders.run),
                asyncio.to_thread(expire_orders.run),
            )
            assert payment.status_code == 409
            assert payment.json()["error_code"] in {"order_expired", "order_state_conflict"}
            assert buyer.status_code == 200 and buyer.json()["status"] == "CANCELLED"
            assert first["cancelled_count"] + second["cancelled_count"] <= 1
            assert await persisted_order_inventory(listing) == (10, 0, 0, 0)

    run_api(scenario)



def test_payment_blocked_past_expiry_rolls_back_before_next_scan(
    run_api, identity, monkeypatch, payment_signing,
):
    monkeypatch.setattr(routes.send_email, "delay", lambda *args: None)

    async def scenario(client):
        await require_isolated_expiry_scan()
        seller, seller_headers = await sign_in(client, identity())
        _, headers = await sign_in(client, identity("b"))
        async with order_listing(client, seller, seller_headers) as (_, listing):
            placed = await place_order(client, headers, listing, "expiry-while-waiting", quantity=3)
            assert placed.status_code == 201
            order = placed.json()
            async with async_engine.begin() as connection:
                await connection.execute(text("""
                    UPDATE orders SET expires_at=clock_timestamp()+interval '2 seconds' WHERE uid=:uid
                """), {"uid": UUID(order["uid"])})

            callback = None
            try:
                async with async_engine.begin() as held:
                    await held.execute(
                        text("SELECT uid FROM listings WHERE uid=:listing FOR UPDATE"), {"listing": listing}
                    )
                    blocker = (await held.execute(text("SELECT pg_backend_pid()"))).scalar_one()
                    callback = asyncio.create_task(pay(client, callback_payload(order, "blocked-past-expiry")))
                    await wait_for_listing_waiter(blocker)
                    async with asyncio.timeout(5):
                        while not (await held.execute(text("""
                            SELECT expires_at <= clock_timestamp() FROM orders WHERE uid=:uid
                        """), {"uid": UUID(order["uid"])})).scalar_one():
                            await asyncio.sleep(0.05)
                    skipped = await asyncio.to_thread(expire_orders.run)
                    assert skipped["cancelled_count"] == 0
            finally:
                if callback is not None:
                    result = await callback

            assert result.status_code == 409 and result.json()["error_code"] == "order_expired"
            assert await paid_events(order["uid"]) == 0
            assert await persisted_order_inventory(listing) == (7, 3, 1, 3)
            recovered = await asyncio.to_thread(expire_orders.run)
            assert recovered["cancelled_count"] == 1
            assert await persisted_order_inventory(listing) == (10, 0, 0, 0)

    run_api(scenario)
