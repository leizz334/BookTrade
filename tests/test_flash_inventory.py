import asyncio
from contextlib import asynccontextmanager
from datetime import timedelta
from uuid import UUID, uuid4

import pytest
from pydantic import SecretStr, ValidationError
from sqlalchemy import func, text
from sqlalchemy.ext.asyncio import async_sessionmaker
from sqlmodel import select
from sqlmodel.ext.asyncio.session import AsyncSession

from src.config import Config
from src.db.main import async_engine
from src.errors import IdempotencyConflict
from src.flash_sales.inventory import lock_activity, settle_closed_stock
from src.flash_sales.schemas import FlashPurchase
from src.flash_sales.service import FlashSaleService, Purchase, fingerprint, operation_uid
from src.orders.service import OrderService
from src.orders.tasks import scan_expired_batch

from test_authorization import sign_in
from test_order_creation import ORDERS, order_listing, place_order
from test_order_payment import SIGNING_SECRET, make_expired, pay

FLASH = "/api/v1/flash-sales"
sessions = async_sessionmaker(async_engine, class_=AsyncSession, expire_on_commit=False)
service = FlashSaleService()


@asynccontextmanager
async def flash_listing(client, owner, headers, **options):
    async with order_listing(client, owner, headers, **options) as (_, listing):
        try:
            yield listing
        finally:
            async with async_engine.begin() as conn:
                await conn.execute(text("""
                    DELETE FROM flash_requests USING flash_activities
                    WHERE flash_requests.activity_uid=flash_activities.uid AND listing_uid=:uid
                """), {"uid": listing})
                await conn.execute(text("""
                    DELETE FROM orders USING flash_activities
                    WHERE orders.flash_activity_uid=flash_activities.uid AND listing_uid=:uid
                """), {"uid": listing})
                await conn.execute(text("DELETE FROM flash_activities WHERE listing_uid=:uid"), {"uid": listing})


async def terms(listing, *, quota=4, price=499):
    async with async_engine.connect() as conn:
        now = await conn.scalar(func.clock_timestamp())
    return {"listing_uid": str(listing), "quota": quota, "price_cents": price,
            "starts_at": (now - timedelta(seconds=10)).isoformat(), "ends_at": (now + timedelta(hours=1)).isoformat()}


async def stock(listing):
    async with async_engine.connect() as conn:
        return tuple((await conn.execute(text("SELECT stock, reserved_stock, flash_stock FROM listings WHERE uid=:uid"),
                                         {"uid": listing})).one())


async def decision(activity, buyer, op, *, expected=None, generation=1):
    buyer = UUID(str(buyer))
    async with sessions.begin() as session:
        now = (await session.exec(select(func.clock_timestamp()))).one()
        data = FlashPurchase(expected_price_cents=expected)
        return await service.finalize(session, Purchase(activity, buyer, operation_uid(activity, buyer, op),
                                                       fingerprint(data), generation, expected, now))


async def open_activity(uid):
    async with sessions.begin() as session:
        row = await lock_activity(session, uid)
        row.status = "ACTIVE"


def test_flash_purchase_validation_and_canonical_hash():
    assert fingerprint(FlashPurchase()) == fingerprint(FlashPurchase(quantity=1))
    assert fingerprint(FlashPurchase()) != fingerprint(FlashPurchase(expected_price_cents=4))
    for quantity in (True, 0, "1", 2):
        with pytest.raises(ValidationError):
            FlashPurchase(quantity=quantity)


def test_activity_permission_integer_price_and_concurrent_allocation(run_api, identity, flash_mode):
    async def scenario(client):
        seller, seller_headers = await sign_in(client, identity())
        _, buyer_headers = await sign_in(client, identity("b"))
        _, admin_headers = await sign_in(client, identity("c"), "admin")
        async with flash_listing(client, seller, seller_headers, stock=5) as listing:
            data = await terms(listing)
            assert (await client.post(f"{FLASH}/", json=data)).status_code == 401
            assert (await client.post(f"{FLASH}/", headers=buyer_headers, json=data)).status_code == 403
            for change in ({"price_cents": "499"}, {"quota": True}, {"ends_at": data["starts_at"]}):
                assert (await client.post(f"{FLASH}/", headers=seller_headers, json={**data, **change})).status_code == 422
            allocated, ordered = await asyncio.gather(
                client.post(f"{FLASH}/", headers=admin_headers, json=data),
                place_order(client, buyer_headers, listing, "parallel", quantity=4),
            )
            assert sorted([allocated.status_code, ordered.status_code]) == [201, 409]
            assert await stock(listing) in ((1, 0, 4), (1, 4, 0))
            last = await client.post(f"{FLASH}/", headers=seller_headers, json={**data, "quota": 1})
            assert last.status_code == 201, last.text
            public = (await client.get(f"{FLASH}/{last.json()['uid']}")).json()
            assert {key: public[key] for key in last.json()} == last.json()
            assert last.json()["status"] == "READY"
            assert last.json()["price_cents"] == 499
            assert await stock(listing) in ((0, 0, 5), (0, 4, 1))
            assert (await client.get(f"{FLASH}/")).status_code == 200
            assert (await client.get(f"{FLASH}/{uuid4()}")).status_code == 404
            spec = (await client.get("/api/v1/openapi.json")).json()["paths"]
            assert f"{FLASH}/" in spec and f"{FLASH}/{{activity_uid}}" in spec

    run_api(scenario)


def test_flash_orders_share_payment_cancel_and_expiry_but_not_ordinary_stock(run_api, identity, flash_mode, monkeypatch):
    monkeypatch.setattr(Config, "SIMULATED_PAYMENT_SECRET", SecretStr(SIGNING_SECRET))

    async def scenario(client):
        seller, seller_headers = await sign_in(client, identity())
        buyer, buyer_headers = await sign_in(client, identity("b"))
        other, other_headers = await sign_in(client, identity("c"))
        extra, _ = await sign_in(client, identity("d"))
        async with flash_listing(client, seller, seller_headers, stock=7) as listing:
            response = await client.post(f"{FLASH}/", headers=seller_headers, json=await terms(listing))
            assert response.status_code == 201, response.text
            activity = UUID(response.json()["uid"])
            await open_activity(activity)
            assert (await decision(activity, seller, "self")).failure_code == "self_purchase"
            assert (await decision(activity, buyer, "incorrect-price", expected=1299)).failure_code == "price_changed"
            assert (await decision(activity, buyer, "older-generation", generation=2)).failure_code == "stale_generation"
            first, replay = await asyncio.gather(*(decision(activity, buyer, "same") for _ in range(2)))
            assert first.status == replay.status == "SUCCEEDED" and first.order_uid == replay.order_uid
            with pytest.raises(IdempotencyConflict):
                await decision(activity, buyer, "same", expected=499)
            assert (await decision(activity, buyer, "different")).failure_code == "buyer_limit"
            assert await stock(listing) == (3, 0, 4)
            order = (await client.get(f"{ORDERS}/{first.order_uid}", headers=buyer_headers)).json()
            assert order["item"]["total_cents"] == 499
            payload = {"order_uid": str(first.order_uid), "txn_id": f"flash-{uuid4()}", "amount_cents": 499}
            assert (await pay(client, payload)).status_code == 200
            assert (await pay(client, payload)).status_code == 200
            assert await stock(listing) == (3, 0, 3)

            second = await decision(activity, other, "cancel")
            replies = await asyncio.gather(*(client.post(f"{ORDERS}/{second.order_uid}/cancel", headers=other_headers)
                                             for _ in range(3)))
            assert all(reply.status_code == 200 for reply in replies)
            assert (await decision(activity, other, "still-ineligible")).failure_code == "buyer_limit"
            assert await stock(listing) == (3, 0, 3)
            counts = (await client.get(f"{FLASH}/{activity}")).json()
            assert [counts[k] for k in ("available", "reserved", "sold", "returned")] == [3, 0, 1, 0]

            third = await decision(activity, extra, "expire-after-close")
            async with sessions.begin() as session:
                active = await lock_activity(session, activity)
                active.status = "CLOSING"
                await settle_closed_stock(session, active)
                await settle_closed_stock(session, active)
            assert await stock(listing) == (5, 0, 1)
            await make_expired(str(third.order_uid))
            assert (await scan_expired_batch(sessions, 1, OrderService()))["cancelled_count"] == 1
            assert await stock(listing) == (6, 0, 0)
            counts = (await client.get(f"{FLASH}/{activity}")).json()
            assert [counts[k] for k in ("available", "reserved", "sold", "returned")] == [0, 0, 1, 3]

    run_api(scenario)


def test_restock_cannot_consume_flash_return_capacity(run_api, identity, flash_mode):
    async def scenario(client):
        seller, headers = await sign_in(client, identity())
        async with flash_listing(client, seller, headers, stock=2_147_483_647) as listing:
            response = await client.post(f"{FLASH}/", headers=headers, json=await terms(listing, quota=2))
            assert response.status_code == 201
            assert (await client.post(f"/api/v1/listings/{listing}/stock/restock", headers=headers,
                                      json={"quantity": 1})).status_code == 409
            assert await stock(listing) == (2_147_483_645, 0, 2)

    run_api(scenario)
