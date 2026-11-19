import asyncio
from datetime import datetime
from uuid import UUID, uuid4

import pytest
from sqlalchemy import text
from sqlmodel.ext.asyncio.session import AsyncSession

from src.auth import routes
from src.db.main import async_engine
from src.db.models import OrderStatus
from src.errors import OrderStateConflict
from src.orders.service import needs_cancellation

from test_authorization import sign_in
from test_listings import LISTINGS
from test_order_creation import (
    AVAILABLE_AND_RESERVED,
    ORDERS,
    order_listing,
    persisted_order_inventory,
    place_order,
)


def test_cancellation_transition_only_changes_pending_orders():
    assert needs_cancellation(OrderStatus.PENDING_PAYMENT) is True
    assert needs_cancellation(OrderStatus.CANCELLED) is False
    with pytest.raises(OrderStateConflict):
        needs_cancellation(OrderStatus.PAID)


def test_concurrent_cancellation_returns_only_the_target_order_stock_once(run_api, identity, monkeypatch):
    monkeypatch.setattr(routes.send_email, "delay", lambda *args: None)

    async def scenario(client):
        seller, seller_headers = await sign_in(client, identity())
        _, buyer_headers = await sign_in(client, identity("b"))
        _, other_headers = await sign_in(client, identity("c"))
        async with order_listing(client, seller, seller_headers) as (_, listing):
            first = await place_order(client, buyer_headers, listing, "cancel-one", quantity=3)
            second = await place_order(client, other_headers, listing, "keep-pending", quantity=2)
            assert (first.status_code, second.status_code) == (201, 201)
            assert await persisted_order_inventory(listing) == (5, 5, 2, 5)

            order = first.json()
            path = f"{ORDERS}/{order['uid']}/cancel"
            retries = await asyncio.gather(*(client.post(path, headers=buyer_headers) for _ in range(20)))
            assert all(response.status_code == 200 for response in retries)
            cancelled = retries[0].json()
            assert cancelled["status"] == "CANCELLED" and cancelled["item"] == order["item"]
            assert datetime.fromisoformat(cancelled["update_at"]) > datetime.fromisoformat(order["update_at"])
            assert all(response.json() == cancelled for response in retries)
            assert await persisted_order_inventory(listing) == (8, 2, 1, 2)

            retry = await client.post(path, headers=buyer_headers)
            assert retry.status_code == 200 and retry.json() == cancelled
            reused_key = await place_order(client, buyer_headers, listing, "cancel-one", quantity=3)
            assert reused_key.status_code == 200 and reused_key.json() == cancelled
            assert await persisted_order_inventory(listing) == (8, 2, 1, 2)

    run_api(scenario)


def test_cancellation_authorization_and_paid_state_do_not_change_stock(run_api, identity, monkeypatch):
    monkeypatch.setattr(routes.send_email, "delay", lambda *args: None)

    async def scenario(client):
        seller, seller_headers = await sign_in(client, identity())
        _, buyer_headers = await sign_in(client, identity("b"))
        _, admin_headers = await sign_in(client, identity("c"), role="admin")
        async with order_listing(client, seller, seller_headers) as (_, listing):
            created = await place_order(client, buyer_headers, listing, "paid-fixture", quantity=3)
            assert created.status_code == 201
            uid = created.json()["uid"]
            target = f"{ORDERS}/{uid}/cancel"
            assert (await client.post(target)).status_code == 401
            assert (await client.post(target, headers=seller_headers)).status_code == 403
            assert (await client.post(target, headers=admin_headers)).status_code == 403
            assert (await client.post(f"{ORDERS}/bad/cancel", headers=buyer_headers)).status_code == 422
            missing = await client.post(f"{ORDERS}/{uuid4()}/cancel", headers=buyer_headers)
            assert missing.status_code == 404 and missing.json()["error_code"] == "order_not_found"
            assert await persisted_order_inventory(listing) == (7, 3, 1, 3)

            async with async_engine.begin() as connection:
                await connection.execute(text("UPDATE orders SET status='PAID' WHERE uid=:uid"), {"uid": UUID(uid)})
                await connection.execute(
                    text("UPDATE listings SET reserved_stock=reserved_stock-3 WHERE uid=:listing"),
                    {"listing": listing},
                )
            paid = await client.post(target, headers=buyer_headers)
            assert paid.status_code == 409 and paid.json()["error_code"] == "order_state_conflict"
            detail = await client.get(f"{ORDERS}/{uid}", headers=buyer_headers)
            assert detail.status_code == 200 and detail.json()["status"] == "PAID"
            assert await persisted_order_inventory(listing) == (7, 0, 0, 0)

    run_api(scenario)


def test_expired_pending_order_can_be_cancelled_after_listing_is_deactivated(
    run_api, identity, monkeypatch,
):
    monkeypatch.setattr(routes.send_email, "delay", lambda *args: None)

    async def scenario(client):
        seller, seller_headers = await sign_in(client, identity())
        _, buyer_headers = await sign_in(client, identity("b"))
        async with order_listing(client, seller, seller_headers, stock=5) as (_, listing):
            created = await place_order(client, buyer_headers, listing, "expiring", quantity=3)
            assert created.status_code == 201
            uid = created.json()["uid"]
            restocked = await client.post(
                f"{LISTINGS}/{listing}/stock/restock", headers=seller_headers, json={"quantity": 2_147_483_642},
            )
            assert restocked.status_code == 200 and restocked.json()["stock"] == 2_147_483_644
            assert (await client.post(f"{LISTINGS}/{listing}/deactivate", headers=seller_headers)).status_code == 200
            async with async_engine.begin() as connection:
                await connection.execute(text("""
                    UPDATE orders
                    SET created_at=now()-interval '30 minutes', expires_at=now()-interval '15 minutes'
                    WHERE uid=:uid
                """), {"uid": UUID(uid)})

            cancelled = await client.post(f"{ORDERS}/{uid}/cancel", headers=buyer_headers)
            assert cancelled.status_code == 200 and cancelled.json()["status"] == "CANCELLED"
            assert await persisted_order_inventory(listing) == (2_147_483_647, 0, 0, 0)
            assert (await client.get(f"{LISTINGS}/{listing}")).status_code == 404

    run_api(scenario)


def test_cancellation_rolls_back_order_state_and_restock_on_database_error(run_api, identity, monkeypatch):
    monkeypatch.setattr(routes.send_email, "delay", lambda *args: None)

    async def scenario(client):
        seller, seller_headers = await sign_in(client, identity())
        _, buyer_headers = await sign_in(client, identity("b"))
        async with order_listing(client, seller, seller_headers) as (_, listing):
            created = await place_order(client, buyer_headers, listing, "cancel-failure", quantity=3)
            assert created.status_code == 201
            uid = created.json()["uid"]
            target = f"{ORDERS}/{uid}/cancel"
            observed = []

            async def reject_before_commit(session):
                connection = await session.connection()
                params = {"uid": UUID(uid), "listing": listing}
                changed = await connection.execute(text("SELECT status FROM orders WHERE uid=:uid"), params)
                stock = await connection.execute(AVAILABLE_AND_RESERVED, params)
                observed.append((changed.scalar_one(), tuple(stock.one())))
                await connection.execute(text("UPDATE listings SET reserved_stock=-1 WHERE uid=:listing"), params)

            with monkeypatch.context() as fault:
                fault.setattr(AsyncSession, "commit", reject_before_commit)
                rejected = await client.post(target, headers=buyer_headers)
            assert rejected.status_code == 500 and observed == [("CANCELLED", (10, 0))]
            assert await persisted_order_inventory(listing) == (7, 3, 1, 3)
            detail = await client.get(f"{ORDERS}/{uid}", headers=buyer_headers)
            assert detail.json() == created.json()

            retry = await client.post(target, headers=buyer_headers)
            assert retry.status_code == 200 and retry.json()["status"] == "CANCELLED"
            assert await persisted_order_inventory(listing) == (10, 0, 0, 0)

    run_api(scenario)
