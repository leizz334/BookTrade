import asyncio
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, Mock
from uuid import UUID, uuid4

from sqlalchemy import text

from src.auth import routes
from src.db.main import async_engine
from src.db.models import Order, OrderItem
from src.orders.service import OrderService

from test_authorization import API, sign_in
from test_listings import LISTINGS
from test_order_creation import ORDERS, order_listing, place_order


def test_order_page_limits_items_and_has_no_next_page_at_upper_bound():
    created_at = datetime(2026, 1, 1, tzinfo=UTC)
    order = Order(
        uid=uuid4(), buyer_uid=uuid4(), status="PENDING_PAYMENT",
        created_at=created_at, update_at=created_at, expires_at=created_at + timedelta(minutes=15),
    )
    item = OrderItem(
        order_uid=order.uid, listing_uid=uuid4(), book_uid=uuid4(), seller_uid=uuid4(),
        book_title="Snapshot", unit_price_cents=123, quantity=2, total_cents=246,
    )
    rows = Mock()
    rows.all.return_value = [(order, item), (order, item)]
    session = Mock(exec=AsyncMock(return_value=rows))
    service = OrderService()

    page = asyncio.run(service.get_buyer_orders(order.buyer_uid, 9999, 1, session))
    assert len(page.items) == 1 and page.items[0].item.book_title == "Snapshot" and page.has_next
    final = asyncio.run(service.get_buyer_orders(order.buyer_uid, 10000, 1, session))
    assert len(final.items) == 1 and final.page == 10000 and not final.has_next


def test_order_detail_protects_other_buyers_and_preserves_original_snapshot(run_api, identity, monkeypatch):
    monkeypatch.setattr(routes.send_email, "delay", lambda *args: None)

    async def scenario(client):
        seller, seller_headers = await sign_in(client, identity())
        _, buyer_headers = await sign_in(client, identity("b"))
        _, other_headers = await sign_in(client, identity("c"))
        _, admin_headers = await sign_in(client, identity("d"), role="admin")
        async with order_listing(client, seller, seller_headers) as (book, listing):
            placement = await place_order(client, buyer_headers, listing, "first", quantity=2)
            assert placement.status_code == 201
            original = placement.json()
            target = f"{ORDERS}/{original['uid']}"

            assert (await client.get(target)).status_code == 401
            assert (await client.get(target, headers=other_headers)).status_code == 403
            assert (await client.get(target, headers=seller_headers)).status_code == 403
            assert (await client.get(target, headers=buyer_headers)).json() == original
            assert (await client.get(target, headers=admin_headers)).json() == original
            missing = await client.get(f"{ORDERS}/{uuid4()}", headers=buyer_headers)
            assert missing.status_code == 404 and missing.json()["error_code"] == "order_not_found"
            assert (await client.get(f"{ORDERS}/bad", headers=buyer_headers)).status_code == 422

            listing_path = f"{LISTINGS}/{listing}"
            price = await client.patch(listing_path, headers=seller_headers, json={"price_cents": 7500})
            assert price.status_code == 200
            book_edit = await client.patch(
                f"{API}/books/{book}", headers=seller_headers, json={"title": "Updated title"}
            )
            assert book_edit.status_code == 200
            deactivated = await client.post(f"{listing_path}/deactivate", headers=seller_headers)
            assert deactivated.status_code == 200

            historical = await client.get(target, headers=buyer_headers)
            assert historical.status_code == 200 and historical.json() == original
            buyer_list = await client.get(f"{ORDERS}/me", headers=buyer_headers)
            assert buyer_list.json()["items"] == [original]
            for headers in (other_headers, seller_headers, admin_headers):
                response = await client.get(f"{ORDERS}/me", headers=headers)
                assert response.status_code == 200 and response.json()["items"] == []

    run_api(scenario)


def test_my_orders_have_bounded_stable_pages_with_tied_timestamps(run_api, identity, monkeypatch):
    monkeypatch.setattr(routes.send_email, "delay", lambda *args: None)

    async def scenario(client):
        seller, seller_headers = await sign_in(client, identity())
        buyer, headers = await sign_in(client, identity("b"))
        _, other_headers = await sign_in(client, identity("c"))
        async with order_listing(client, seller, seller_headers) as (_, listing):
            responses = [await place_order(client, headers, listing, f"page-{n}") for n in range(3)]
            assert all(response.status_code == 201 for response in responses)
            other = await place_order(client, other_headers, listing, "other")
            assert other.status_code == 201
            expected = sorted((UUID(response.json()["uid"]) for response in responses), reverse=True)
            async with async_engine.begin() as connection:
                await connection.execute(text("""
                    UPDATE orders
                    SET created_at=(SELECT min(created_at) FROM orders WHERE buyer_uid=:buyer)
                    WHERE buyer_uid=:buyer
                """), {"buyer": buyer})
            target = f"{ORDERS}/me"
            assert (await client.get(target)).status_code == 401
            for invalid in ({"page": 0}, {"page": 10001}, {"page_size": 0}, {"page_size": 101}):
                assert (await client.get(target, headers=headers, params=invalid)).status_code == 422

            for page, ids, has_next in ((1, expected[:2], True), (2, expected[2:], False), (3, [], False)):
                response = await client.get(target, headers=headers, params={"page": page, "page_size": 2})
                assert response.status_code == 200
                payload = response.json()
                assert (payload["page"], payload["page_size"], payload["has_next"]) == (page, 2, has_next)
                assert [UUID(item["uid"]) for item in payload["items"]] == ids
            other_page = await client.get(target, headers=other_headers)
            assert [item["uid"] for item in other_page.json()["items"]] == [other.json()["uid"]]

    run_api(scenario)
