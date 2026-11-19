import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from uuid import UUID, uuid4

import pytest
from pydantic import ValidationError
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError
from sqlmodel.ext.asyncio.session import AsyncSession

from src.auth import routes
from src.db.main import async_engine
from src.orders.schemas import OrderCreateModel
from src.orders.service import request_fingerprint

from test_authorization import API, sign_in
from test_listings import LISTINGS, create_listing, listing_book


ORDERS = f"{API}/orders"
AVAILABLE_AND_RESERVED = text("SELECT stock, reserved_stock FROM listings WHERE uid=:listing")


@asynccontextmanager
async def order_listing(client, seller, headers, *, stock=10, price_cents=1299):
    async with listing_book(seller) as book:
        response = await create_listing(client, headers, book, stock=stock, price_cents=price_cents)
        assert response.status_code == 201, response.text
        listing = UUID(response.json()["uid"])
        try:
            yield book, listing
        finally:
            async with async_engine.begin() as connection:
                if (await connection.execute(text("SELECT to_regclass('public.order_items')"))).scalar_one():
                    await connection.execute(text("""
                        DELETE FROM orders
                        WHERE uid IN (SELECT order_uid FROM order_items WHERE listing_uid=:listing)
                    """), {"listing": listing})


async def place_order(client, headers, listing, key, *, quantity=1):
    request_headers = dict(headers)
    if key is not None:
        request_headers["Idempotency-Key"] = key
    return await client.post(
        f"{ORDERS}/", headers=request_headers, json={"listing_uid": str(listing), "quantity": quantity},
    )


async def persisted_order_inventory(listing):
    async with async_engine.connect() as connection:
        params = {"listing": listing}
        stock = (await connection.execute(AVAILABLE_AND_RESERVED, params)).one()
        items = (await connection.execute(text("""
            SELECT count(*), coalesce(sum(i.quantity),0)
            FROM order_items i JOIN orders o ON o.uid=i.order_uid
            WHERE i.listing_uid=:listing AND o.status='PENDING_PAYMENT'
        """), params)).one()
        return (*stock, *items)


def test_order_quantity_and_hash_use_canonical_validated_request():
    uid = uuid4()
    first = OrderCreateModel(listing_uid=str(uid).upper(), quantity=2)
    assert request_fingerprint(first) == request_fingerprint(OrderCreateModel(listing_uid=uid, quantity=2))
    assert request_fingerprint(first) != request_fingerprint(OrderCreateModel(listing_uid=uid, quantity=3))
    assert request_fingerprint(first) != request_fingerprint(OrderCreateModel(listing_uid=uuid4(), quantity=2))
    for invalid in (0, -1, True, "2", 1.5, 2_147_483_648):
        with pytest.raises(ValidationError):
            OrderCreateModel(listing_uid=uid, quantity=invalid)


def test_order_creation_checks_identity_listing_state_and_input(run_api, identity, monkeypatch):
    monkeypatch.setattr(routes.send_email, "delay", lambda *args: None)

    async def scenario(client):
        seller, seller_headers = await sign_in(client, identity())
        buyer, buyer_headers = await sign_in(client, identity("b"))
        async with order_listing(client, seller, seller_headers, stock=5) as (book, listing):
            assert (await place_order(client, {}, listing, "guest")).status_code == 401
            for key, quantity in ((None, 2), ("bad key", 2), ("bad-qty", True), ("zero", 0)):
                assert (await place_order(client, buyer_headers, listing, key, quantity=quantity)).status_code == 422
            denied = await place_order(client, seller_headers, listing, "self")
            assert denied.status_code == 403 and denied.json()["error_code"] == "self_purchase"
            missing = await place_order(client, buyer_headers, uuid4(), "missing")
            assert missing.status_code == 404 and missing.json()["error_code"] == "listing_not_found"
            insufficient = await place_order(client, buyer_headers, listing, "business-retry", quantity=6)
            assert insufficient.status_code == 409 and insufficient.json()["error_code"] == "insufficient_stock"

            created = await place_order(client, buyer_headers, listing, "business-retry", quantity=3)
            assert created.status_code == 201, created.text
            order = created.json()
            assert order["buyer_uid"] == str(buyer) and order["status"] == "PENDING_PAYMENT"
            created_at = datetime.fromisoformat(order["created_at"])
            expires_at = datetime.fromisoformat(order["expires_at"])
            assert expires_at - created_at == timedelta(minutes=15)
            assert order["item"] == {
                "listing_uid": str(listing), "book_uid": str(book), "seller_uid": str(seller),
                "book_title": "Original title", "unit_price_cents": 1299, "quantity": 3, "total_cents": 3897,
            }
            assert "idempotency_key" not in order and "request_hash" not in order
            assert await persisted_order_inventory(listing) == (2, 3, 1, 3)

            down = await client.post(f"{LISTINGS}/{listing}/deactivate", headers=seller_headers)
            assert down.status_code == 200
            inactive = await place_order(client, buyer_headers, listing, "inactive")
            assert inactive.status_code == 409 and inactive.json()["error_code"] == "listing_inactive"
            replay = await place_order(client, buyer_headers, listing, "business-retry", quantity=3)
            assert replay.status_code == 200 and replay.json() == order
            assert await persisted_order_inventory(listing) == (2, 3, 1, 3)

    run_api(scenario)


def test_concurrent_idempotency_is_buyer_scoped_and_conflicting_payload_is_rejected(
    run_api, identity, monkeypatch,
):
    monkeypatch.setattr(routes.send_email, "delay", lambda *args: None)

    async def scenario(client):
        seller, seller_headers = await sign_in(client, identity())
        _, buyer_headers = await sign_in(client, identity("b"))
        _, other_headers = await sign_in(client, identity("c"))
        async with order_listing(client, seller, seller_headers) as (_, listing):
            responses = await asyncio.gather(
                *(place_order(client, buyer_headers, listing, "same-key", quantity=2) for _ in range(12))
            )
            assert sorted(response.status_code for response in responses) == [200] * 11 + [201]
            assert len({response.json()["uid"] for response in responses}) == 1
            conflict = await place_order(client, buyer_headers, listing, "same-key", quantity=3)
            assert conflict.status_code == 409 and conflict.json()["error_code"] == "idempotency_conflict"
            other = await place_order(client, other_headers, listing, "same-key", quantity=2)
            assert other.status_code == 201 and other.json()["uid"] != responses[0].json()["uid"]
            assert await persisted_order_inventory(listing) == (6, 4, 2, 4)

    run_api(scenario)


def test_one_hundred_concurrent_orders_for_ten_units_do_not_oversell(run_api, identity, monkeypatch):
    monkeypatch.setattr(routes.send_email, "delay", lambda *args: None)

    async def scenario(client):
        seller, seller_headers = await sign_in(client, identity())
        _, buyer_headers = await sign_in(client, identity("b"))
        async with order_listing(client, seller, seller_headers) as (_, listing):
            results = await asyncio.gather(
                *(place_order(client, buyer_headers, listing, f"race-{index}") for index in range(100))
            )
            accepted = [response for response in results if response.status_code == 201]
            rejected = [response for response in results if response.status_code == 409]
            assert (len(accepted), len(rejected)) == (10, 90)
            assert len({response.json()["uid"] for response in accepted}) == 10
            assert {response.json()["error_code"] for response in rejected} == {"insufficient_stock"}
            assert await persisted_order_inventory(listing) == (0, 10, 10, 10)

    run_api(scenario)


def test_creation_rolls_back_order_item_idempotency_and_stock_on_database_error(
    run_api, identity, monkeypatch,
):
    monkeypatch.setattr(routes.send_email, "delay", lambda *args: None)

    async def scenario(client):
        seller, seller_headers = await sign_in(client, identity())
        buyer, buyer_headers = await sign_in(client, identity("b"))
        async with order_listing(client, seller, seller_headers) as (_, listing):
            observed = []
            params = {"listing": listing, "buyer": buyer, "key": "rollback"}

            async def reject_before_commit(session):
                connection = await session.connection()
                stock = await connection.execute(AVAILABLE_AND_RESERVED, params)
                item = await connection.execute(text("""
                    SELECT i.quantity FROM order_items i JOIN orders o ON o.uid=i.order_uid
                    WHERE o.buyer_uid=:buyer AND o.idempotency_key=:key
                """), params)
                observed.append((tuple(stock.one()), item.scalar_one()))
                await connection.execute(text("UPDATE listings SET stock=-1 WHERE uid=:listing"), params)

            with monkeypatch.context() as fault:
                fault.setattr(AsyncSession, "commit", reject_before_commit)
                failed = await place_order(client, buyer_headers, listing, "rollback", quantity=2)
            assert failed.status_code == 500 and observed == [((8, 2), 2)]
            assert await persisted_order_inventory(listing) == (10, 0, 0, 0)
            retry = await place_order(client, buyer_headers, listing, "rollback", quantity=2)
            assert retry.status_code == 201
            assert await persisted_order_inventory(listing) == (8, 2, 1, 2)

            async with async_engine.begin() as connection:
                with pytest.raises(IntegrityError) as rejected:
                    async with connection.begin_nested():
                        await connection.execute(
                            text("UPDATE order_items SET total_cents=0 WHERE listing_uid=:listing"), params,
                        )
                assert rejected.value.orig.__cause__.constraint_name == "ck_order_items_total"
            filled = await client.post(
                f"{LISTINGS}/{listing}/stock/restock", headers=seller_headers, json={"quantity": 2_147_483_639},
            )
            assert filled.status_code == 409 and filled.json()["error_code"] == "stock_limit_exceeded"

    run_api(scenario)
