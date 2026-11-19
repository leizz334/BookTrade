import asyncio
from hashlib import sha256
from hmac import digest
from uuid import UUID, uuid4

import pytest
from pydantic import SecretStr
from sqlalchemy import text
from sqlmodel.ext.asyncio.session import AsyncSession

from src.auth import routes
from src.config import Config
from src.db.main import async_engine
from src.orders.schemas import SimulatedPaymentModel
from src.orders.service import payment_signature

from test_authorization import sign_in
from test_order_creation import AVAILABLE_AND_RESERVED, ORDERS, order_listing, persisted_order_inventory, place_order


SIGNING_SECRET = "test-only-payment-signing-secret-1234"
SIGNATURE_HEADER = "X-Simulated-Payment-Signature"


@pytest.fixture
def payment_signing(monkeypatch):
    monkeypatch.setitem(vars(Config), "SIMULATED_PAYMENT_SECRET", SecretStr(SIGNING_SECRET))


def signed_headers(payload):
    message = f"{UUID(payload['order_uid'])}:{payload['txn_id']}:{payload['amount_cents']}"
    signature = digest(SIGNING_SECRET.encode(), message.encode("ascii"), sha256).hex()
    return {SIGNATURE_HEADER: signature}


def callback_payload(order, txn_id):
    return {"order_uid": order["uid"], "txn_id": txn_id, "amount_cents": order["item"]["total_cents"]}


async def pay(client, payload, headers=None):
    return await client.post(
        f"{ORDERS}/payments/simulated", json=payload,
        headers=signed_headers(payload) if headers is None else headers,
    )


async def make_expired(uid):
    async with async_engine.begin() as connection:
        return (await connection.execute(text("""
            UPDATE orders
            SET created_at=clock_timestamp()-interval '16 minutes', expires_at=clock_timestamp()-interval '1 second'
            WHERE uid=:uid RETURNING expires_at
        """), {"uid": UUID(uid)})).scalar_one()


async def paid_events(order_uid):
    async with async_engine.connect() as connection:
        return (await connection.execute(
            text("SELECT count(*) FROM order_payments WHERE order_uid=:uid"), {"uid": UUID(order_uid)},
        )).scalar_one()


def test_payment_signature_authenticates_all_callback_fields():
    payload = {"order_uid": str(uuid4()), "txn_id": "test-123", "amount_cents": 550}
    expected = signed_headers(payload)[SIGNATURE_HEADER]
    assert payment_signature(SimulatedPaymentModel(**payload), SIGNING_SECRET) == expected
    changed = SimulatedPaymentModel(**{**payload, "amount_cents": 551})
    assert payment_signature(changed, SIGNING_SECRET) != expected


def test_callback_requires_signature_and_calculates_amount_from_snapshot(
    run_api, identity, monkeypatch, payment_signing,
):
    monkeypatch.setattr(routes.send_email, "delay", lambda *args: None)

    async def scenario(client):
        seller, seller_headers = await sign_in(client, identity())
        _, buyer_headers = await sign_in(client, identity("b"))
        _, admin_headers = await sign_in(client, identity("c"), role="admin")
        async with order_listing(client, seller, seller_headers) as (_, listing):
            response = await place_order(client, buyer_headers, listing, "signature", quantity=2)
            assert response.status_code == 201
            payload = callback_payload(response.json(), "test-signature")
            for auth in ({}, buyer_headers, admin_headers, {SIGNATURE_HEADER: "0" * 64}):
                rejected = await pay(client, payload, auth)
                assert rejected.status_code == 401 and rejected.json()["error_code"] == "invalid_payment_signature"
                assert rejected.headers["WWW-Authenticate"] == 'HMAC realm="simulated-payment"'
            wrong_amount = {**payload, "amount_cents": 1}
            assert (await pay(client, wrong_amount, signed_headers(payload))).status_code == 401
            rejected = await pay(client, wrong_amount)
            assert rejected.status_code == 409 and rejected.json()["error_code"] == "payment_amount_mismatch"
            with monkeypatch.context() as settings:
                settings.setattr(Config, "SIMULATED_PAYMENT_SECRET", None)
                assert (await pay(client, payload)).status_code == 503
            unknown = await pay(client, {**payload, "order_uid": str(uuid4())})
            assert unknown.status_code == 404 and unknown.json()["error_code"] == "order_not_found"
            assert await persisted_order_inventory(listing) == (8, 2, 1, 2)
            confirmed = await pay(client, payload)
            assert confirmed.status_code == 200 and confirmed.json()["status"] == "PAID"
            assert confirmed.json()["amount_cents"] == 2598
            assert await persisted_order_inventory(listing) == (8, 0, 0, 0)
            assert await paid_events(payload["order_uid"]) == 1

    run_api(scenario)


def test_txn_is_unique_under_concurrency_and_replay_keeps_original_receipt(
    run_api, identity, monkeypatch, payment_signing,
):
    monkeypatch.setattr(routes.send_email, "delay", lambda *args: None)

    async def scenario(client):
        seller, seller_headers = await sign_in(client, identity())
        _, buyer_headers = await sign_in(client, identity("b"))
        async with order_listing(client, seller, seller_headers) as (_, listing):
            first = (await place_order(client, buyer_headers, listing, "first", quantity=2)).json()
            second = (await place_order(client, buyer_headers, listing, "second", quantity=2)).json()
            payloads = [callback_payload(order, "shared-txn") for order in (first, second)]
            responses = await asyncio.gather(*(pay(client, payload) for payload in payloads))
            assert sorted(response.status_code for response in responses) == [200, 409]
            accepted, rejected = sorted(responses, key=lambda response: response.status_code)
            assert rejected.json()["error_code"] == "payment_txn_conflict"
            receipt = accepted.json()
            original = next(payload for payload in payloads if payload["order_uid"] == receipt["order_uid"])
            repeats = await asyncio.gather(*(pay(client, original) for _ in range(10)))
            assert all(response.status_code == 200 and response.json() == receipt for response in repeats)
            tampered = await pay(client, {**original, "amount_cents": original["amount_cents"] + 1})
            assert tampered.status_code == 409 and tampered.json()["error_code"] == "payment_txn_conflict"
            new_txn = await pay(client, {**original, "txn_id": "other-txn"})
            assert new_txn.status_code == 409 and new_txn.json()["error_code"] == "order_state_conflict"
            assert await paid_events(original["order_uid"]) == 1
            assert await persisted_order_inventory(listing) == (6, 2, 1, 2)

    run_api(scenario)


def test_payment_rejects_expired_pending_and_competes_with_buyer_cancellation(
    run_api, identity, monkeypatch, payment_signing,
):
    monkeypatch.setattr(routes.send_email, "delay", lambda *args: None)

    async def scenario(client):
        seller, seller_headers = await sign_in(client, identity())
        _, buyer_headers = await sign_in(client, identity("b"))
        async with order_listing(client, seller, seller_headers) as (_, listing):
            expired = (await place_order(client, buyer_headers, listing, "expired", quantity=3)).json()
            await make_expired(expired["uid"])
            refused = await pay(client, callback_payload(expired, "expiry-txn"))
            assert refused.status_code == 409 and refused.json()["error_code"] == "order_expired"
            assert await paid_events(expired["uid"]) == 0
            order = (await place_order(client, buyer_headers, listing, "race", quantity=2)).json()
            target = f"{ORDERS}/{order['uid']}/cancel"
            result, cancelled = await asyncio.gather(
                pay(client, callback_payload(order, "race-txn")), client.post(target, headers=buyer_headers),
            )
            assert sorted((result.status_code, cancelled.status_code)) == [200, 409]
            if result.status_code == 200:
                assert result.json()["status"] == "PAID"
                assert await persisted_order_inventory(listing) == (5, 3, 1, 3)
            else:
                assert cancelled.json()["status"] == "CANCELLED"
                assert await persisted_order_inventory(listing) == (7, 3, 1, 3)

    run_api(scenario)


def test_payment_event_state_and_reservation_roll_back_on_postgres_error(
    run_api, identity, monkeypatch, payment_signing,
):
    monkeypatch.setattr(routes.send_email, "delay", lambda *args: None)

    async def scenario(client):
        seller, seller_headers = await sign_in(client, identity())
        _, buyer_headers = await sign_in(client, identity("b"))
        async with order_listing(client, seller, seller_headers) as (_, listing):
            order = (await place_order(client, buyer_headers, listing, "pay-rollback", quantity=2)).json()
            payload = callback_payload(order, "rollback-txn")
            observed = []
            params = {"listing": listing, "uid": UUID(order["uid"]), "txn": payload["txn_id"]}

            async def reject_before_commit(session):
                connection = await session.connection()
                state = await connection.execute(text("""
                    SELECT o.status, p.txn_id FROM orders o JOIN order_payments p ON p.order_uid=o.uid
                    WHERE o.uid=:uid
                """), params)
                stock = await connection.execute(AVAILABLE_AND_RESERVED, params)
                observed.append((tuple(state.one()), tuple(stock.one())))
                await connection.execute(text("UPDATE listings SET reserved_stock=-1 WHERE uid=:listing"), params)

            with monkeypatch.context() as fault:
                fault.setattr(AsyncSession, "commit", reject_before_commit)
                failed = await pay(client, payload)
            assert failed.status_code == 500 and observed == [(("PAID", "rollback-txn"), (8, 0))]
            assert await paid_events(order["uid"]) == 0
            assert await persisted_order_inventory(listing) == (8, 2, 1, 2)
            assert (await pay(client, payload)).status_code == 200
            assert await paid_events(order["uid"]) == 1
            assert await persisted_order_inventory(listing) == (8, 0, 0, 0)

    run_api(scenario)
