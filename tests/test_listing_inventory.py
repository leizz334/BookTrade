import asyncio
from uuid import UUID, uuid4

import pytest
from pydantic import ValidationError
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError

from src.auth import routes
from src.db.main import async_engine
from src.errors import InsufficientStock, StockLimitExceeded
from src.listings.schemas import ListingCreateModel, StockAdjustmentModel, StockRestockModel
from src.listings.service import adjusted_stock

from test_authorization import sign_in
from test_listings import LISTINGS, create_listing, listing_book


def test_inventory_quantity_contract_rejects_zero_deltas_and_non_integers():
    assert ListingCreateModel(book_uid=uuid4(), price_cents=1).stock == 0
    assert StockRestockModel(quantity=1).quantity == 1
    assert StockAdjustmentModel(delta=-1).delta == -1
    for invalid in (0, True, 1.5, "2", 2_147_483_648):
        with pytest.raises(ValidationError):
            StockAdjustmentModel(delta=invalid)
        with pytest.raises(ValidationError):
            StockRestockModel(quantity=invalid)
    with pytest.raises(ValidationError):
        StockRestockModel(quantity=-1)


def test_stock_calculation_rejects_underflow_and_overflow():
    assert adjusted_stock(3, -3) == 0
    assert adjusted_stock(3, 2) == 5
    assert adjusted_stock(2_147_483_646, 1) == 2_147_483_647
    with pytest.raises(InsufficientStock):
        adjusted_stock(3, -4)
    with pytest.raises(StockLimitExceeded):
        adjusted_stock(2_147_483_647, 1)


def test_stock_initialization_permissions_bounds_and_database_constraint(
    run_api, identity, monkeypatch,
):
    monkeypatch.setattr(routes.send_email, "delay", lambda *args: None)

    async def scenario(client):
        owner, headers = await sign_in(client, identity())
        _, other = await sign_in(client, identity("b"))
        _, admin = await sign_in(client, identity("c"), role="admin")
        async with listing_book(owner) as book:
            for invalid in (-1, "2", True, 1.5, 2_147_483_648):
                assert (await create_listing(client, headers, book, stock=invalid)).status_code == 422
            created = await create_listing(client, headers, book, stock=5)
            assert created.status_code == 201 and created.json()["stock"] == 5
            uid = created.json()["uid"]
            path = f"{LISTINGS}/{uid}/stock"
            assert (await client.patch(path, json={"delta": -2})).status_code == 401
            assert (await client.patch(path, headers=other, json={"delta": -2})).status_code == 403
            assert (await client.post(f"{path}/restock", headers=other, json={"quantity": 2})).status_code == 403
            assert (await client.patch(path, headers=headers, json={"delta": 0})).status_code == 422
            assert (await client.post(f"{path}/restock", headers=headers, json={"quantity": -1})).status_code == 422
            bypass = await client.patch(
                f"{LISTINGS}/{uid}", headers=headers, json={"price_cents": 1299, "stock": 0}
            )
            assert bypass.status_code == 422
            assert (await client.get(f"{LISTINGS}/{uid}")).json()["stock"] == 5

            missing = await client.patch(f"{LISTINGS}/{uuid4()}/stock", headers=headers, json={"delta": 1})
            assert missing.status_code == 404 and missing.json()["error_code"] == "listing_not_found"
            denied = await client.patch(path, headers=headers, json={"delta": -6})
            assert denied.status_code == 409 and denied.json()["error_code"] == "insufficient_stock"
            replenished = await client.post(f"{path}/restock", headers=admin, json={"quantity": 2})
            assert replenished.status_code == 200 and replenished.json()["stock"] == 7
            reduced = await client.patch(path, headers=headers, json={"delta": -7})
            assert reduced.status_code == 200 and reduced.json()["stock"] == 0
            at_limit = await client.patch(path, headers=headers, json={"delta": 2_147_483_647})
            assert at_limit.status_code == 200 and at_limit.json()["stock"] == 2_147_483_647
            overflow = await client.post(f"{path}/restock", headers=headers, json={"quantity": 1})
            assert overflow.status_code == 409 and overflow.json()["error_code"] == "stock_limit_exceeded"

            params = {"uid": UUID(uid)}
            async with async_engine.begin() as connection:
                with pytest.raises(IntegrityError) as rejected:
                    async with connection.begin_nested():
                        await connection.execute(text("UPDATE listings SET stock=-1 WHERE uid=:uid"), params)
                assert rejected.value.orig.__cause__.constraint_name == "ck_listings_stock_nonnegative"
                result = await connection.execute(text("SELECT stock FROM listings WHERE uid=:uid"), params)
                assert result.scalar_one() == 2_147_483_647

            down = await client.post(f"{LISTINGS}/{uid}/deactivate", headers=headers)
            assert down.status_code == 200
            inactive = await client.post(f"{path}/restock", headers=admin, json={"quantity": 1})
            assert inactive.status_code == 409 and inactive.json()["error_code"] == "listing_inactive"
            assert (await client.patch(path, headers=headers, json={"delta": -1})).status_code == 409
            relisted = await create_listing(client, headers, book)
            assert relisted.status_code == 201 and relisted.json()["stock"] == 0

    run_api(scenario)


def test_concurrent_restock_and_adjustment_preserve_available_stock(run_api, identity, monkeypatch):
    monkeypatch.setattr(routes.send_email, "delay", lambda *args: None)

    async def scenario(client):
        owner, headers = await sign_in(client, identity())
        async with listing_book(owner) as book:
            created = await create_listing(client, headers, book, stock=12)
            assert created.status_code == 201
            uid = created.json()["uid"]
            path = f"{LISTINGS}/{uid}/stock"
            changes = await asyncio.gather(
                *(client.post(f"{path}/restock", headers=headers, json={"quantity": 2}) for _ in range(12)),
                *(client.patch(path, headers=headers, json={"delta": -1}) for _ in range(12)),
            )
            assert [response.status_code for response in changes] == [200] * 24
            assert (await client.get(f"{LISTINGS}/{uid}")).json()["stock"] == 24

            removals = await asyncio.gather(
                *(client.patch(path, headers=headers, json={"delta": -10}) for _ in range(4))
            )
            assert sorted(response.status_code for response in removals) == [200, 200, 409, 409]
            assert {response.json()["error_code"] for response in removals if response.status_code == 409} == {
                "insufficient_stock"
            }
            async with async_engine.connect() as connection:
                row = await connection.execute(text("SELECT stock FROM listings WHERE uid=:uid"), {"uid": UUID(uid)})
                assert row.scalar_one() == 4

    run_api(scenario)


def test_adjustment_observes_committed_reservation_before_subtracting_available_stock(
    run_api, identity, monkeypatch,
):
    monkeypatch.setattr(routes.send_email, "delay", lambda *args: None)

    async def wait_for_lock_wait(blocker):
        async with async_engine.connect() as watcher:
            for _ in range(100):
                waiting = await watcher.execute(text("""
                    SELECT EXISTS (
                        SELECT 1 FROM pg_locks WHERE NOT granted AND :blocker = ANY(pg_blocking_pids(pid))
                    )
                """), {"blocker": blocker})
                if waiting.scalar_one():
                    return
                await asyncio.sleep(0.03)
        pytest.fail("The concurrent adjustment did not wait for the reservation")

    async def scenario(client):
        owner, headers = await sign_in(client, identity())
        async with listing_book(owner) as book:
            created = await create_listing(client, headers, book, stock=5)
            assert created.status_code == 201
            uid = created.json()["uid"]
            path = f"{LISTINGS}/{uid}/stock"
            adjustment = None
            try:
                async with async_engine.begin() as reservation:
                    blocker = (await reservation.execute(text("SELECT pg_backend_pid()"))).scalar_one()
                    reserved = await reservation.execute(
                        text("UPDATE listings SET stock=stock-3 WHERE uid=:uid AND status='ACTIVE' AND stock>=3"),
                        {"uid": UUID(uid)},
                    )
                    assert reserved.rowcount == 1
                    adjustment = asyncio.create_task(
                        asyncio.wait_for(client.patch(path, headers=headers, json={"delta": -3}), timeout=10)
                    )
                    await wait_for_lock_wait(blocker)
            finally:
                if adjustment is not None:
                    result = await adjustment
            assert result.status_code == 409 and result.json()["error_code"] == "insufficient_stock"
            assert (await client.get(f"{LISTINGS}/{uid}")).json()["stock"] == 2
            corrected = await client.patch(path, headers=headers, json={"delta": -2})
            assert corrected.status_code == 200 and corrected.json()["stock"] == 0

    run_api(scenario)
