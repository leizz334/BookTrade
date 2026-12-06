"""BT3-M4-T2 verification: End-to-end cross-service flash order creation over RabbitMQ,
Order & Inventory Inbox commit-before-ACK crash recovery, Order buyer_limit rejection &
idempotent Redis stock return, Flash Payment Pivot (/flash-sales/orders/{uid}/simulate-payment),
open-activity cancel & auto-expiry stock return, and cross-service reconciliation.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
import json
import os
from pathlib import Path
import subprocess
import time
from uuid import uuid4

import httpx
import pytest

ROOT = Path(__file__).resolve().parents[2]
WSL = ["wsl.exe", "-d", "Ubuntu-24.04", "-u", "root", "--exec"]
GATEWAY_URL = os.environ.get("BT3_GATEWAY_URL", "http://127.0.0.1:18180")


def _run(cmd: list[str], *, check: bool = True, input_text: str | None = None) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        cmd,
        input=input_text,
        encoding="utf-8",
        errors="replace",
        capture_output=True,
        check=check,
    )


def _stack_live() -> bool:
    try:
        return (
            httpx.get(f"{GATEWAY_URL}/api/v1/listings/", timeout=1.5).headers.get("x-service-name") == "inventory"
            and httpx.get(f"{GATEWAY_URL}/api/v1/orders/me", timeout=1.5).headers.get("x-service-name") == "order"
        )
    except Exception:
        return False


pytestmark = pytest.mark.skipif(not _stack_live(), reason="booktrade-bt3 4-service stack is not live")


def _pg_exec(role: str, db: str, pw_var: str, sql: str, *, check: bool = True) -> subprocess.CompletedProcess[str]:
    script = (
        f'. /home/panda/.booktrade-bt3.env && '
        f'docker exec -i -e PGPASSWORD="${pw_var}" booktrade-bt3-postgres-1 '
        f'psql -v ON_ERROR_STOP=1 -h 127.0.0.1 -U {role} -d {db} -t -A'
    )
    return _run([*WSL, "sh", "-c", script], input_text=sql, check=check)


def _compose(*args: str, extra_env: str = "") -> subprocess.CompletedProcess[str]:
    repo = _run([*WSL, "wslpath", "-a", ROOT.as_posix()]).stdout.strip()
    env_prefix = f"{extra_env} " if extra_env else ""
    cmd = (
        f"{env_prefix}docker compose -p booktrade-bt3 "
        f"--env-file /home/panda/.booktrade-bt3.env "
        f"-f {repo}/deploy/bt3/compose.bt3.yml "
        + " ".join(args)
    )
    return _run([*WSL, "sh", "-c", cmd])


def _wait_healthy(container: str, timeout: float = 40.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        r = _run([*WSL, "docker", "inspect", "-f", "{{.State.Health.Status}}", container], check=False)
        if r.returncode == 0 and r.stdout.strip() == "healthy":
            return
        time.sleep(0.5)
    raise AssertionError(f"{container} did not become healthy within {timeout}s")


def _exec_in(container: str, py_code: str) -> dict:
    res = _run([*WSL, "docker", "exec", "-i", container, "python", "-"], input_text=py_code, check=False)
    assert res.returncode == 0, f"{container} script failed:\nSTDOUT:\n{res.stdout}\nSTDERR:\n{res.stderr}"
    lines = [line.strip() for line in res.stdout.splitlines() if line.strip()]
    assert lines, f"No output from {container}. STDERR:\n{res.stderr}"
    return json.loads(lines[-1])


def _auth_token_helper(uid: str, kind: str = "verify") -> str:
    py = f'import json; from uuid import UUID; from services.auth.security import create_email_token; print(json.dumps({{"t": create_email_token(UUID("{uid}"), "{kind}")}}))'
    res = _run([*WSL, "docker", "exec", "-i", "booktrade-bt3-auth-api-1", "python", "-"], input_text=py)
    return json.loads(res.stdout.strip().splitlines()[-1])["t"]


def _signup_verified(client: httpx.Client, prefix: str, *, role: str = "user") -> dict:
    tag = uuid4().hex[:5]
    email = f"{prefix}-{tag}@example.org"
    username = f"{prefix[:2]}{tag}"
    password = "M4T2FlashPass123!"
    r = client.post(
        "/api/v1/auth/signup",
        json={"email": email, "username": username, "first_name": "Fl", "last_name": "Two", "password": password},
    )
    assert r.status_code == 201, r.text
    uid = r.json()["user"]["uid"]
    assert client.get(f"/api/v1/auth/verify/{_auth_token_helper(uid)}").status_code == 200
    if role != "user":
        _pg_exec("bt3_auth", "auth_db", "BT3_AUTH_DB_PASSWORD", f"UPDATE users SET role='{role}' WHERE uid='{uid}';")
    lr = client.post("/api/v1/auth/login", json={"email": email, "password": password})
    assert lr.status_code == 200, lr.text
    tok = lr.json()["access_token"]
    return {"uid": uid, "headers": {"Authorization": f"Bearer {tok}"}}


def _create_book_and_listing(client: httpx.Client, seller: dict, *, stock: int = 10, price_cents: int = 3000) -> tuple[str, str]:
    tag = uuid4().hex[:6]
    b = client.post(
        "/api/v1/books/",
        headers=seller["headers"],
        json={
            "title": f"M4T2 Flash Book {tag}",
            "author": "Flash Author",
            "publisher": "Flash Press",
            "published_date": "2024-06-01",
            "page_count": 200,
            "language": "en",
        },
    )
    assert b.status_code == 201, b.text
    book_uid = b.json()["uid"]
    for _ in range(40):
        cnt = _pg_exec(
            "bt3_inventory",
            "inventory_db",
            "BT3_INVENTORY_DB_PASSWORD",
            f"SELECT count(*) FROM book_catalog_projection WHERE book_uid='{book_uid}';",
        ).stdout.strip()
        if cnt == "1":
            break
        time.sleep(0.15)
    lst = client.post(
        "/api/v1/listings/",
        headers=seller["headers"],
        json={"book_uid": book_uid, "price_cents": price_cents, "stock": stock},
    )
    assert lst.status_code == 201, lst.text
    return book_uid, lst.json()["uid"]


def _wait_flash_result(client: httpx.Client, request_id: str, headers: dict, *, target: set[str], timeout: float = 15.0) -> dict:
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        r = client.get(f"/api/v1/flash-sales/requests/{request_id}", headers=headers)
        assert r.status_code == 200, r.text
        last = r.json()
        if last["status"] in target:
            return last
        time.sleep(0.2)
    raise AssertionError(f"Flash request {request_id} did not reach {target}; last={last}")


def _cleanup(*, users: list[str], books: list[str], activities: list[str] = ()) -> None:
    if activities:
        ja = ", ".join(f"'{a}'" for a in activities)
        _pg_exec(
            "bt3_order",
            "order_db",
            "BT3_ORDER_DB_PASSWORD",
            f"DELETE FROM order_payments WHERE order_uid IN (SELECT uid FROM orders WHERE flash_activity_uid IN ({ja}));"
            f"DELETE FROM saga_operations WHERE order_uid IN (SELECT uid FROM orders WHERE flash_activity_uid IN ({ja}));"
            f"DELETE FROM orders WHERE flash_activity_uid IN ({ja});"
            f"DELETE FROM outbox_events;",
            check=False,
        )
        _pg_exec(
            "bt3_inventory",
            "inventory_db",
            "BT3_INVENTORY_DB_PASSWORD",
            f"DELETE FROM flash_requests WHERE activity_uid IN ({ja});"
            f"DELETE FROM inventory_reservations WHERE activity_uid IN ({ja});"
            f"DELETE FROM flash_activities WHERE uid IN ({ja});"
            f"DELETE FROM outbox_events;",
            check=False,
        )
    if books:
        jb = ", ".join(f"'{b}'" for b in books)
        _pg_exec(
            "bt3_order",
            "order_db",
            "BT3_ORDER_DB_PASSWORD",
            f"DELETE FROM order_payments WHERE order_uid IN (SELECT order_uid FROM order_items WHERE book_uid IN ({jb}));"
            f"DELETE FROM saga_operations WHERE order_uid IN (SELECT order_uid FROM order_items WHERE book_uid IN ({jb}));"
            f"DELETE FROM orders WHERE uid IN (SELECT order_uid FROM order_items WHERE book_uid IN ({jb}));",
            check=False,
        )
        _pg_exec(
            "bt3_inventory",
            "inventory_db",
            "BT3_INVENTORY_DB_PASSWORD",
            f"DELETE FROM inventory_reservations WHERE listing_uid IN (SELECT uid FROM listings WHERE book_uid IN ({jb}));"
            f"DELETE FROM flash_requests WHERE activity_uid IN (SELECT uid FROM flash_activities WHERE listing_uid IN (SELECT uid FROM listings WHERE book_uid IN ({jb})));"
            f"DELETE FROM flash_activities WHERE listing_uid IN (SELECT uid FROM listings WHERE book_uid IN ({jb}));"
            f"DELETE FROM listings WHERE book_uid IN ({jb});"
            f"DELETE FROM book_catalog_projection WHERE book_uid IN ({jb});",
            check=False,
        )
        _pg_exec(
            "bt3_catalog",
            "catalog_db",
            "BT3_CATALOG_DB_PASSWORD",
            f"DELETE FROM books WHERE uid IN ({jb}); DELETE FROM outbox_events;",
            check=False,
        )
    if users:
        ju = ", ".join(f"'{u}'" for u in users)
        _pg_exec("bt3_order", "order_db", "BT3_ORDER_DB_PASSWORD", f"DELETE FROM saga_operations WHERE buyer_uid IN ({ju});", check=False)
        _pg_exec("bt3_inventory", "inventory_db", "BT3_INVENTORY_DB_PASSWORD", f"DELETE FROM seller_projection WHERE user_uid IN ({ju});", check=False)
        _pg_exec("bt3_auth", "auth_db", "BT3_AUTH_DB_PASSWORD", f"DELETE FROM users WHERE uid IN ({ju}); DELETE FROM outbox_events;", check=False)


def test_cross_service_flash_order_lifecycle_payment_cancel_expiry_and_rejection_compensation():
    """Full live 4-service flash lifecycle:
    1. Default simulate-payment stays 404 when FLASH_SALE_TEST_MODE=false.
    2. Opt-in enable on inventory-api + order-api: b1 & b2 buy quota=2 -> async RabbitMQ -> Order creates
       official PENDING_PAYMENT orders -> Inventory links order_uid -> SUCCEEDED.
    3. b1 pays via /api/v1/flash-sales/orders/{uid}/simulate-payment (routed to order-api, Pivot TX) ->
       idempotent replay -> Inventory commits RESERVED->COMMITTED, sold=1, flash_stock decremented.
    4. b2 cancels open-activity flash order -> Order ReleaseReservation -> Inventory returns stock to
       available + LOCAL_CELERY flash.stock.return -> Redis stock=1 -> b2 still blocked (buyer_limit),
       b3 wins returned slot!
    5. b3 order auto-expires via order-worker -> ReleaseReservation -> stock returns to available + Redis!
    6. Order buyer_limit rejection path (simulated duplicate flash.stock_reserved.v1 for b1 with new order_uid) ->
       Order emits flash.order_rejected.v1 -> Inventory releases reservation & restores stock + Redis!
    7. Cross-service /reconciliation (all 6 diffs == 0) & order reconcile_cli ok=true!
    """
    users: list[str] = []
    books: list[str] = []
    activities: list[str] = []
    redis_keys: list[str] = []

    with httpx.Client(base_url=GATEWAY_URL, timeout=10.0) as client:
        # 1) Default fail-closed check on Order's flash simulate-payment route
        b_def = _signup_verified(client, "m4def")
        users.append(b_def["uid"])
        r_def = client.post(f"/api/v1/flash-sales/orders/{uuid4()}/simulate-payment", headers=b_def["headers"])
        assert r_def.status_code == 404 and r_def.headers.get("x-service-name") == "order", (r_def.status_code, r_def.headers)

    # Enable opt-in flash mode on inventory-api + order-api for live verification!
    _compose("up", "-d", "--no-deps", "inventory-api", "order-api", extra_env="BT3_FLASH_SALE_TEST_MODE=true")
    _wait_healthy("booktrade-bt3-inventory-api-1")
    _wait_healthy("booktrade-bt3-order-api-1")

    try:
        with httpx.Client(base_url=GATEWAY_URL, timeout=10.0) as client:
            seller = _signup_verified(client, "m42s")
            b1 = _signup_verified(client, "m42a")
            b2 = _signup_verified(client, "m42b")
            b3 = _signup_verified(client, "m42c")
            users.extend([seller["uid"], b1["uid"], b2["uid"], b3["uid"]])

            book_uid, listing_uid = _create_book_and_listing(client, seller, stock=8, price_cents=3200)
            books.append(book_uid)

            now = datetime.now(UTC)
            r_act = client.post(
                "/api/v1/flash-sales/",
                headers=seller["headers"],
                json={
                    "listing_uid": listing_uid,
                    "admission_mode": "REDIS",
                    "price_cents": 1500,
                    "quota": 2,
                    "starts_at": (now - timedelta(minutes=1)).isoformat(),
                    "ends_at": (now + timedelta(minutes=20)).isoformat(),
                },
            )
            assert r_act.status_code == 201, r_act.text
            act_uid = r_act.json()["uid"]
            activities.append(act_uid)
            ledger_key = f"booktrade:bt3:flash:{{{act_uid}}}:1:ledger"
            stream_key = f"booktrade:bt3:flash:{{{act_uid}}}:1:stream"
            redis_keys.extend([ledger_key, stream_key])

            assert client.post(f"/api/v1/flash-sales/{act_uid}/activate", headers=seller["headers"]).status_code == 200

            # 2) b1 & b2 submit -> 202 QUEUED -> live workers automatically converge to SUCCEEDED with real orders!
            p1 = client.post(
                f"/api/v1/flash-sales/{act_uid}/purchase",
                headers={**b1["headers"], "Idempotency-Key": "b1-buy", "X-Flash-Generation": "1"},
                json={"expected_price_cents": 1500},
            )
            p2 = client.post(
                f"/api/v1/flash-sales/{act_uid}/purchase",
                headers={**b2["headers"], "Idempotency-Key": "b2-buy", "X-Flash-Generation": "1"},
                json={"expected_price_cents": 1500},
            )
            assert p1.status_code == 202 and p2.status_code == 202
            res1 = _wait_flash_result(client, p1.json()["request_id"], b1["headers"], target={"SUCCEEDED"})
            res2 = _wait_flash_result(client, p2.json()["request_id"], b2["headers"], target={"SUCCEEDED"})
            ord1_uid = res1["order_uid"]
            ord2_uid = res2["order_uid"]
            assert ord1_uid and ord2_uid and ord1_uid != ord2_uid

            # Replay purchase after SUCCEEDED returns 200 with order_uid!
            p1_rep = client.post(
                f"/api/v1/flash-sales/{act_uid}/purchase",
                headers={**b1["headers"], "Idempotency-Key": "b1-buy", "X-Flash-Generation": "1"},
                json={"expected_price_cents": 1500},
            )
            assert p1_rep.status_code == 200 and p1_rep.json()["order_uid"] == ord1_uid

            # Verify Order detail on order-api has immutable snapshot & flash_activity_uid!
            o1 = client.get(f"/api/v1/orders/{ord1_uid}", headers=b1["headers"])
            assert o1.status_code == 200 and o1.json()["status"] == "PENDING_PAYMENT"
            assert o1.json()["flash_activity_uid"] == act_uid and o1.json()["item"]["total_cents"] == 1500

            # 3) Payment Pivot via /api/v1/flash-sales/orders/{ord1}/simulate-payment (routed to order-api!)
            # Other buyer rejected with 403/404; ordinary order rejected with 404.
            assert client.post(f"/api/v1/flash-sales/orders/{ord1_uid}/simulate-payment", headers=b2["headers"]).status_code in (403, 404)
            ord_norm = client.post(
                "/api/v1/orders/",
                headers={**b1["headers"], "Idempotency-Key": f"norm-{uuid4().hex[:6]}"},
                json={"listing_uid": listing_uid, "quantity": 1},
            )
            assert ord_norm.status_code == 201
            assert client.post(f"/api/v1/flash-sales/orders/{ord_norm.json()['uid']}/simulate-payment", headers=b1["headers"]).status_code == 404
            # Cancel ordinary order to keep listing clean
            assert client.post(f"/api/v1/orders/{ord_norm.json()['uid']}/cancel", headers=b1["headers"]).status_code == 200

            pay1 = client.post(f"/api/v1/flash-sales/orders/{ord1_uid}/simulate-payment", headers=b1["headers"])
            assert pay1.status_code == 200 and pay1.headers.get("x-service-name") == "order", pay1.text
            assert pay1.json()["status"] == "PAID" and pay1.json()["amount_cents"] == 1500
            # Idempotent replay returns identical 200 receipt!
            pay1_rep = client.post(f"/api/v1/flash-sales/orders/{ord1_uid}/simulate-payment", headers=b1["headers"])
            assert pay1_rep.status_code == 200 and pay1_rep.json()["txn_id"] == pay1.json()["txn_id"]

            # Wait for async CommitReservation -> Inventory COMMITTED (sold=1, reserved=1, flash_stock=1) & Order Saga COMPLETED:COMMITTED!
            deadline = time.monotonic() + 15.0
            while time.monotonic() < deadline:
                s_row = _pg_exec("bt3_order", "order_db", "BT3_ORDER_DB_PASSWORD", f"SELECT status || ':' || settlement_state FROM saga_operations WHERE order_uid='{ord1_uid}';").stdout.strip()
                a_row = _pg_exec("bt3_inventory", "inventory_db", "BT3_INVENTORY_DB_PASSWORD", f"SELECT available || ':' || reserved || ':' || sold FROM flash_activities WHERE uid='{act_uid}';").stdout.strip()
                if s_row == "COMPLETED:COMMITTED" and a_row == "0:1:1":
                    break
                time.sleep(0.25)
            assert s_row == "COMPLETED:COMMITTED" and a_row == "0:1:1", (s_row, a_row)

            # 4) b2 cancels open-activity flash order -> Order ReleaseReservation -> Inventory returns available=1 + Redis stock=1!
            c2 = client.post(f"/api/v1/orders/{ord2_uid}/cancel", headers=b2["headers"])
            assert c2.status_code == 200 and c2.json()["status"] == "CANCELLED"
            deadline = time.monotonic() + 15.0
            r_stock = None
            while time.monotonic() < deadline:
                r_stock = _run([*WSL, "docker", "exec", "booktrade-bt3-redis-critical-1", "redis-cli", "HGET", ledger_key, "stock"]).stdout.strip()
                a_row = _pg_exec("bt3_inventory", "inventory_db", "BT3_INVENTORY_DB_PASSWORD", f"SELECT available || ':' || reserved || ':' || sold FROM flash_activities WHERE uid='{act_uid}';").stdout.strip()
                if r_stock == "1" and a_row == "1:0:1":
                    break
                time.sleep(0.25)
            assert r_stock == "1" and a_row == "1:0:1", (r_stock, a_row)

            # b2 still cannot re-buy (1-per-buyer persists after cancel), while b3 wins the returned slot!
            assert client.post(
                f"/api/v1/flash-sales/{act_uid}/purchase",
                headers={**b2["headers"], "Idempotency-Key": "b2-second", "X-Flash-Generation": "1"},
                json={},
            ).json()["failure_code"] == "buyer_limit"

            p3 = client.post(
                f"/api/v1/flash-sales/{act_uid}/purchase",
                headers={**b3["headers"], "Idempotency-Key": "b3-buy", "X-Flash-Generation": "1"},
                json={},
            )
            assert p3.status_code == 202
            res3 = _wait_flash_result(client, p3.json()["request_id"], b3["headers"], target={"SUCCEEDED"})
            ord3_uid = res3["order_uid"]
            assert ord3_uid is not None

            # 5) Auto-expiry on b3's flash order via order-worker -> ReleaseReservation -> available=1 & Redis stock=1!
            _pg_exec(
                "bt3_order",
                "order_db",
                "BT3_ORDER_DB_PASSWORD",
                f"UPDATE orders SET created_at = clock_timestamp() - interval '20 minutes', "
                f"expires_at = clock_timestamp() - interval '5 seconds' WHERE uid = '{ord3_uid}';",
            )
            deadline = time.monotonic() + 20.0
            while time.monotonic() < deadline:
                st3 = client.get(f"/api/v1/orders/{ord3_uid}", headers=b3["headers"]).json()["status"]
                r_stock = _run([*WSL, "docker", "exec", "booktrade-bt3-redis-critical-1", "redis-cli", "HGET", ledger_key, "stock"]).stdout.strip()
                a_row = _pg_exec("bt3_inventory", "inventory_db", "BT3_INVENTORY_DB_PASSWORD", f"SELECT available || ':' || reserved || ':' || sold FROM flash_activities WHERE uid='{act_uid}';").stdout.strip()
                if st3 == "CANCELLED" and r_stock == "1" and a_row == "1:0:1":
                    break
                time.sleep(0.3)
            assert st3 == "CANCELLED" and r_stock == "1" and a_row == "1:0:1", (st3, r_stock, a_row)

            # 6) Cross-service Order buyer_limit rejection compensation:
            #    Simulate Inventory having a PROCESSING reservation for b1 (who ALREADY owns ord1 in order_db!)
            #    and emitting flash.stock_reserved.v1 -> Order rejects (buyer_limit) -> Inventory releases & restores stock+Redis!
            dup_req_uid = str(uuid4())
            inject_py = f"""
import asyncio, json
from uuid import UUID
from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from bt_common.messaging import ROUTING_FLASH_STOCK_RESERVED, enqueue_rabbitmq_event
from services.inventory.config import get_settings
from services.inventory.flash.runtime import SaleKeys, redis_client
from services.inventory.models import (
    InventoryFlashActivity, InventoryFlashRequest, InventoryOutboxEvent, InventoryReservation, ReservationStatus
)
from services.inventory.reservations_service import reservation_id_for_order

async def main():
    s = get_settings()
    engine = create_async_engine(s.DATABASE_URL, pool_size=2, max_overflow=0)
    sessions = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
    act_uid = UUID("{act_uid}")
    req_uid = UUID("{dup_req_uid}")
    b1_uid = UUID("{b1['uid']}")
    listing_uid = UUID("{listing_uid}")
    book_uid = UUID("{book_uid}")
    seller_uid = UUID("{seller['uid']}")
    res_id = reservation_id_for_order(req_uid)

    async with redis_client() as r:
        await r.hset(SaleKeys(act_uid, 1).ledger, "stock", "0")

    async with sessions.begin() as session:
        now = (await session.execute(select(func.clock_timestamp()))).scalar_one()
        await session.execute(
            update(InventoryFlashActivity)
            .where(InventoryFlashActivity.uid == act_uid, InventoryFlashActivity.available > 0)
            .values(available=InventoryFlashActivity.available - 1, reserved=InventoryFlashActivity.reserved + 1)
        )
        session.add(InventoryFlashRequest(
            uid=req_uid, activity_uid=act_uid, buyer_uid=b1_uid, generation=1,
            request_hash="e" * 64, status="PROCESSING",
        ))
        session.add(InventoryReservation(
            reservation_id=res_id, order_uid=req_uid, buyer_uid=b1_uid, listing_uid=listing_uid,
            activity_uid=act_uid, generation=1, quantity=1, unit_price_cents=1500,
            book_uid=book_uid, seller_uid=seller_uid, book_title="Dup Test",
            status=ReservationStatus.RESERVED, cancel_tombstone=False,
            created_at=now, updated_at=now,
        ))
        enqueue_rabbitmq_event(
            session, InventoryOutboxEvent,
            routing_key=ROUTING_FLASH_STOCK_RESERVED, event_type=ROUTING_FLASH_STOCK_RESERVED,
            producer="inventory", aggregate_id=req_uid, kind="EVENT",
            payload={{
                "request_uid": str(req_uid), "order_uid": str(req_uid), "reservation_id": str(res_id),
                "activity_uid": str(act_uid), "generation": 1, "buyer_uid": str(b1_uid),
                "listing_uid": str(listing_uid), "book_uid": str(book_uid), "seller_uid": str(seller_uid),
                "book_title": "Dup Test", "unit_price_cents": 1500, "quantity": 1, "request_hash": "e" * 64,
            }},
        )
    await engine.dispose()
    print(json.dumps({{"ok": True}}))

asyncio.run(main())
"""
            assert _exec_in("booktrade-bt3-inventory-api-1", inject_py)["ok"] is True

            # Wait for Order to reject with buyer_limit -> Inventory releases reservation & restores available=1 + Redis stock=1!
            rej_res = _wait_flash_result(client, f"{act_uid}.{dup_req_uid}", b1["headers"], target={"FAILED"})
            assert rej_res["failure_code"] == "buyer_limit" and rej_res["order_uid"] is None, rej_res
            deadline = time.monotonic() + 15.0
            while time.monotonic() < deadline:
                r_stock = _run([*WSL, "docker", "exec", "booktrade-bt3-redis-critical-1", "redis-cli", "HGET", ledger_key, "stock"]).stdout.strip()
                a_row = _pg_exec("bt3_inventory", "inventory_db", "BT3_INVENTORY_DB_PASSWORD", f"SELECT available || ':' || reserved || ':' || sold FROM flash_activities WHERE uid='{act_uid}';").stdout.strip()
                res_st = _pg_exec("bt3_inventory", "inventory_db", "BT3_INVENTORY_DB_PASSWORD", f"SELECT status FROM inventory_reservations WHERE order_uid='{dup_req_uid}';").stdout.strip()
                if r_stock == "1" and a_row == "1:0:1" and res_st == "RELEASED":
                    break
                time.sleep(0.25)
            assert r_stock == "1" and a_row == "1:0:1" and res_st == "RELEASED", (r_stock, a_row, res_st)

            # 7) Full cross-service reconciliation: ALL 6 diffs == 0 & Order reconcile_cli ok=true!
            rec = client.get(f"/api/v1/flash-sales/{act_uid}/reconciliation", headers=seller["headers"])
            assert rec.status_code == 200, rec.text
            rec_data = rec.json()
            assert set(rec_data.keys()) >= {
                "quota_difference",
                "reserved_difference",
                "sold_difference",
                "listing_difference",
                "order_pending_difference",
                "order_paid_difference",
            }, rec_data
            assert all(v == 0 for v in rec_data.values()), rec_data

            cli_rec = _run([*WSL, "docker", "exec", "booktrade-bt3-order-api-1", "python", "-m", "services.order.reconcile_cli", "reconcile"])
            assert json.loads(cli_rec.stdout.strip().splitlines()[-1])["ok"] is True
    finally:
        if redis_keys:
            _run([*WSL, "docker", "exec", "booktrade-bt3-redis-critical-1", "redis-cli", "DEL", *redis_keys], check=False)
        _cleanup(users=users, books=books, activities=activities)
        _compose("up", "-d", "--no-deps", "inventory-api", "order-api")
        _wait_healthy("booktrade-bt3-inventory-api-1")
        _wait_healthy("booktrade-bt3-order-api-1")


def test_order_and_inventory_inbox_consumer_crash_before_commit_and_before_ack():
    """Explicitly inject crashes BEFORE PG commit and AFTER PG commit BEFORE RabbitMQ ACK
    on BOTH order.flash_orders and inventory.flash_replies Inbox consumers!
    """
    tag = uuid4().hex[:6]
    act_uid = str(uuid4())
    req_uid = str(uuid4())
    buyer_uid = str(uuid4())
    seller_uid = str(uuid4())
    listing_uid = str(uuid4())
    book_uid = str(uuid4())

    # 1) Order Inbox crash before commit & after commit before ACK
    order_crash_py = f"""
import asyncio, json, os
from uuid import UUID, uuid4
import aio_pika
from sqlalchemy import delete, func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from bt_common.messaging import (
    EVENTS_EXCHANGE, ROUTING_FLASH_STOCK_RESERVED, RabbitMQPublisher,
    TransactionalInboxConsumer, build_envelope, declare_service_queue,
)
from services.order.models import Order, OrderInboxMessage, OrderOutboxEvent, SagaOperation
from services.order.service import handle_flash_stock_reserved, reservation_id_for_order

async def main():
    engine = create_async_engine(os.environ["DATABASE_URL"], pool_size=2, max_overflow=0)
    sessions = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
    amqp_url = os.environ["RABBITMQ_URL"]
    q_name = "bt3.test.m4t2.ord.{tag}"
    rk = "test.m4t2.ord.{tag}.v1"
    consumer_name = "test.m4t2.ord.{tag}"
    order_uid = UUID("{req_uid}")
    res_id = reservation_id_for_order(order_uid)

    conn = await aio_pika.connect(amqp_url, timeout=5.0)
    pub = RabbitMQPublisher(amqp_url)
    try:
        ch = await conn.channel()
        await declare_service_queue(ch, queue_name=q_name, exchange_name=EVENTS_EXCHANGE, routing_keys=[rk])

        env = build_envelope(
            event_type=ROUTING_FLASH_STOCK_RESERVED, producer="inventory", aggregate_id=order_uid,
            payload={{
                "request_uid": str(order_uid), "order_uid": str(order_uid), "reservation_id": str(res_id),
                "activity_uid": "{act_uid}", "generation": 1, "buyer_uid": "{buyer_uid}",
                "listing_uid": "{listing_uid}", "book_uid": "{book_uid}", "seller_uid": "{seller_uid}",
                "book_title": "Crash Test Book", "unit_price_cents": 1200, "quantity": 1, "request_hash": "a" * 64,
            }},
        )
        await pub.publish_envelope(env, routing_key=rk)

        # Crash BEFORE commit -> PG rolled back, message retried
        async def fail_before_commit(session, envelope):
            await handle_flash_stock_reserved(session, envelope)
            raise RuntimeError("injected_order_pre_commit_crash")

        c1 = TransactionalInboxConsumer(
            amqp_url=amqp_url, queue_name=q_name, exchange_name=EVENTS_EXCHANGE, routing_keys=[rk],
            consumer_name=consumer_name, sessions=sessions, inbox_model=OrderInboxMessage,
            handler=fail_before_commit, service_name="order-test", retry_base_seconds=0.05,
        )
        assert await c1.consume_once(timeout=3.0) == "retried"
        async with sessions() as session:
            assert await session.get(Order, order_uid) is None
            assert (await session.execute(select(func.count()).select_from(OrderInboxMessage).where(OrderInboxMessage.consumer == consumer_name))).scalar_one() == 0

        # Crash AFTER commit BEFORE ACK -> PG committed Order + Inbox + Outbox, redelivery hits Inbox dedup!
        async def crash_before_ack(envelope):
            raise RuntimeError("injected_order_post_commit_pre_ack_crash")

        c2 = TransactionalInboxConsumer(
            amqp_url=amqp_url, queue_name=q_name, exchange_name=EVENTS_EXCHANGE, routing_keys=[rk],
            consumer_name=consumer_name, sessions=sessions, inbox_model=OrderInboxMessage,
            handler=handle_flash_stock_reserved, service_name="order-test", retry_base_seconds=0.05,
            on_after_commit_before_ack=crash_before_ack,
        )
        try:
            await c2.consume_once(timeout=3.0)
            raise AssertionError("Expected pre-ACK crash")
        except RuntimeError as err:
            assert "pre_ack_crash" in str(err)

        # Broker redelivers the un-ACKed message -> normal consumer deduplicates via Inbox and ACKs!
        c3 = TransactionalInboxConsumer(
            amqp_url=amqp_url, queue_name=q_name, exchange_name=EVENTS_EXCHANGE, routing_keys=[rk],
            consumer_name=consumer_name, sessions=sessions, inbox_model=OrderInboxMessage,
            handler=handle_flash_stock_reserved, service_name="order-test",
        )
        assert await c3.consume_once(timeout=3.0) == "duplicate_skipped"

        async with sessions() as session:
            assert await session.get(Order, order_uid) is not None
            out_cnt = (await session.execute(select(func.count()).select_from(OrderOutboxEvent).where(OrderOutboxEvent.payload["aggregate_id"].astext == str(order_uid)))).scalar_one()
            assert out_cnt == 1, f"Expected exactly 1 Outbox event, got {{out_cnt}}"
        print(json.dumps({{"ok": True}}))
    finally:
        try:
            ch2 = await conn.channel()
            for qn in (q_name, q_name + ".dlq"):
                try:
                    await ch2.queue_delete(qn)
                except Exception:
                    pass
        except Exception:
            pass
        await conn.close()
        await pub.close()
        async with sessions.begin() as session:
            await session.execute(delete(SagaOperation).where(SagaOperation.order_uid == order_uid))
            await session.execute(delete(Order).where(Order.uid == order_uid))
            await session.execute(delete(OrderInboxMessage).where(OrderInboxMessage.consumer == consumer_name))
            await session.execute(delete(OrderOutboxEvent).where(OrderOutboxEvent.payload["aggregate_id"].astext == str(order_uid)))
        # If live order-worker relayed the synthetic flash.order_created.v1 before SQL cleanup,
        # remove ONLY this test's synthetic message from bt3.inventory.flash_replies.dlq so DLQ alerts stay clean.
        await asyncio.sleep(0.6)
        try:
            c_dlq = await aio_pika.connect(amqp_url, timeout=3.0)
            try:
                ch_dlq = await c_dlq.channel()
                dlq = await ch_dlq.declare_queue("bt3.inventory.flash_replies.dlq", passive=True)
                requeue_later = []
                for _ in range(20):
                    dm = await dlq.get(no_ack=False, fail=False)
                    if dm is None:
                        break
                    if str(order_uid).encode() in dm.body:
                        await dm.ack()
                    else:
                        requeue_later.append(dm)
                for dm in requeue_later:
                    await dm.nack(requeue=True)
            finally:
                await c_dlq.close()
        except Exception:
            pass
        await engine.dispose()

asyncio.run(main())
"""
    assert _exec_in("booktrade-bt3-order-api-1", order_crash_py)["ok"] is True

    # 2) Inventory flash_replies Inbox crash before commit & after commit before ACK
    inv_crash_py = f"""
import asyncio, json, os
from datetime import UTC, datetime, timedelta
from uuid import UUID
import aio_pika
from sqlalchemy import delete, func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from bt_common.messaging import (
    EVENTS_EXCHANGE, ROUTING_FLASH_ORDER_CREATED, RabbitMQPublisher,
    TransactionalInboxConsumer, build_envelope, declare_service_queue,
)
from services.inventory.flash.replies import handle_flash_order_reply
from services.inventory.models import (
    InventoryFlashActivity, InventoryFlashRequest, InventoryInboxMessage, InventoryListing,
)
from services.inventory.reservations_service import reservation_id_for_order

async def main():
    engine = create_async_engine(os.environ["DATABASE_URL"], pool_size=2, max_overflow=0)
    sessions = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
    amqp_url = os.environ["RABBITMQ_URL"]
    q_name = "bt3.test.m4t2.inv.{tag}"
    rk = "test.m4t2.inv.{tag}.v1"
    consumer_name = "test.m4t2.inv.{tag}"
    listing_uid = UUID("{listing_uid}")
    act_uid = UUID("{act_uid}")
    req_uid = UUID("{req_uid}")
    buyer_uid = UUID("{buyer_uid}")
    seller_uid = UUID("{seller_uid}")
    book_uid = UUID("{book_uid}")
    res_id = reservation_id_for_order(req_uid)

    now = datetime.now(UTC)
    async with sessions.begin() as session:
        session.add(InventoryListing(uid=listing_uid, book_uid=book_uid, seller_uid=seller_uid, price_cents=2000, stock=5, flash_stock=1, status="ACTIVE"))
        await session.flush()
        session.add(InventoryFlashActivity(uid=act_uid, listing_uid=listing_uid, status="ACTIVE", generation=1, admission_mode="REDIS", price_cents=1200, quota=1, available=0, reserved=1, sold=0, returned=0, starts_at=now - timedelta(minutes=1), ends_at=now + timedelta(minutes=10)))
        await session.flush()
        session.add(InventoryFlashRequest(uid=req_uid, activity_uid=act_uid, buyer_uid=buyer_uid, generation=1, request_hash="a" * 64, status="PROCESSING"))

    conn = await aio_pika.connect(amqp_url, timeout=5.0)
    pub = RabbitMQPublisher(amqp_url)
    try:
        ch = await conn.channel()
        await declare_service_queue(ch, queue_name=q_name, exchange_name=EVENTS_EXCHANGE, routing_keys=[rk])
        env = build_envelope(
            event_type=ROUTING_FLASH_ORDER_CREATED, producer="order", aggregate_id=req_uid, kind="REPLY",
            payload={{
                "request_uid": str(req_uid), "order_uid": str(req_uid), "reservation_id": str(res_id),
                "activity_uid": str(act_uid), "generation": 1, "buyer_uid": str(buyer_uid),
            }},
        )
        await pub.publish_envelope(env, routing_key=rk)

        async def fail_before_commit(session, envelope):
            await handle_flash_order_reply(session, envelope)
            raise RuntimeError("injected_inv_pre_commit_crash")

        c1 = TransactionalInboxConsumer(
            amqp_url=amqp_url, queue_name=q_name, exchange_name=EVENTS_EXCHANGE, routing_keys=[rk],
            consumer_name=consumer_name, sessions=sessions, inbox_model=InventoryInboxMessage,
            handler=fail_before_commit, service_name="inv-test", retry_base_seconds=0.05,
        )
        assert await c1.consume_once(timeout=3.0) == "retried"
        async with sessions() as session:
            fr = await session.get(InventoryFlashRequest, req_uid)
            assert fr.status == "PROCESSING" and fr.order_uid is None

        async def crash_before_ack(envelope):
            raise RuntimeError("injected_inv_post_commit_pre_ack_crash")

        c2 = TransactionalInboxConsumer(
            amqp_url=amqp_url, queue_name=q_name, exchange_name=EVENTS_EXCHANGE, routing_keys=[rk],
            consumer_name=consumer_name, sessions=sessions, inbox_model=InventoryInboxMessage,
            handler=handle_flash_order_reply, service_name="inv-test", retry_base_seconds=0.05,
            on_after_commit_before_ack=crash_before_ack,
        )
        try:
            await c2.consume_once(timeout=3.0)
            raise AssertionError("Expected pre-ACK crash")
        except RuntimeError as err:
            assert "pre_ack_crash" in str(err)

        c3 = TransactionalInboxConsumer(
            amqp_url=amqp_url, queue_name=q_name, exchange_name=EVENTS_EXCHANGE, routing_keys=[rk],
            consumer_name=consumer_name, sessions=sessions, inbox_model=InventoryInboxMessage,
            handler=handle_flash_order_reply, service_name="inv-test",
        )
        assert await c3.consume_once(timeout=3.0) == "duplicate_skipped"
        async with sessions() as session:
            fr = await session.get(InventoryFlashRequest, req_uid)
            assert fr.status == "SUCCEEDED" and fr.order_uid == req_uid
        print(json.dumps({{"ok": True}}))
    finally:
        try:
            ch2 = await conn.channel()
            for qn in (q_name, q_name + ".dlq"):
                try:
                    await ch2.queue_delete(qn)
                except Exception:
                    pass
        except Exception:
            pass
        await conn.close()
        await pub.close()
        async with sessions.begin() as session:
            await session.execute(delete(InventoryFlashRequest).where(InventoryFlashRequest.uid == req_uid))
            await session.execute(delete(InventoryFlashActivity).where(InventoryFlashActivity.uid == act_uid))
            await session.execute(delete(InventoryListing).where(InventoryListing.uid == listing_uid))
            await session.execute(delete(InventoryInboxMessage).where(InventoryInboxMessage.consumer == consumer_name))
        await engine.dispose()

asyncio.run(main())
"""
    assert _exec_in("booktrade-bt3-inventory-api-1", inv_crash_py)["ok"] is True
