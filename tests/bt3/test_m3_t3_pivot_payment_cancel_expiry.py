"""BT3-M3-T3 verification: Payment Pivot Transaction (sync PAID + async CommitReservation Outbox,
broker outage recovery, duplicate/conflict payment), Payment-vs-Cancel high-concurrency mutual
exclusion, 6-way concurrent cancel single-return, Order-owned expiry adjudication, and in-flight
PROCESSING cancel tombstone blocking late reservation.
"""

from __future__ import annotations

import json
import subprocess
import time
from uuid import uuid4

import httpx
import pytest

WSL = ["wsl.exe", "-d", "Ubuntu-24.04", "-u", "root", "--exec"]
GATEWAY_URL = "http://127.0.0.1:18180"


def _run(cmd: list[str], *, check: bool = True, input_text: str | None = None) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        cmd,
        input=input_text,
        encoding="utf-8",
        errors="replace",
        capture_output=True,
        check=check,
    )


def _m3_running() -> bool:
    ps = _run([*WSL, "docker", "ps", "--filter", "name=booktrade-bt3-", "--format", "{{.Names}}"], check=False).stdout
    return "booktrade-bt3-order-api-1" in ps and "booktrade-bt3-inventory-api-1" in ps


pytestmark = pytest.mark.skipif(
    not _m3_running(),
    reason="booktrade-bt3 order-api and inventory-api are not running",
)


def _pg_exec(role: str, db: str, pw_var: str, sql: str, *, check: bool = True) -> subprocess.CompletedProcess[str]:
    script = (
        f". /home/panda/.booktrade-bt3.env && "
        f'docker exec -i -e PGPASSWORD="${pw_var}" booktrade-bt3-postgres-1 '
        f"psql -v ON_ERROR_STOP=1 -h 127.0.0.1 -U {role} -d {db} -t -A"
    )
    return _run([*WSL, "sh", "-c", script], input_text=sql, check=check)


def _py_in(container: str, code: str) -> str:
    res = _run([*WSL, "docker", "exec", "-i", container, "python", "-"], input_text=code, check=False)
    if res.returncode != 0:
        raise AssertionError(
            f"python in {container} failed ({res.returncode}):\nSTDOUT:\n{res.stdout}\nSTDERR:\n{res.stderr}"
        )
    return res.stdout.strip()


def _create_verified_user(prefix: str) -> tuple[str, str, str]:
    tag = uuid4().hex[:5]
    uname = f"{prefix}{tag}"[:8]
    email = f"{uname}@example.org"
    r_up = httpx.post(
        f"{GATEWAY_URL}/api/v1/auth/signup",
        json={
            "first_name": "M3",
            "last_name": "T3",
            "username": uname,
            "email": email,
            "password": "Password123!",
        },
        timeout=5.0,
    )
    assert r_up.status_code == 201, r_up.text
    uid = r_up.json()["user"]["uid"]
    token_json = _py_in(
        "booktrade-bt3-auth-api-1",
        f'import json; from uuid import UUID; from services.auth.security import create_email_token; print(json.dumps({{"t": create_email_token(UUID("{uid}"), "verify")}}))',
    )
    verify_token = json.loads(token_json.splitlines()[-1])["t"]
    r_v = httpx.get(f"{GATEWAY_URL}/api/v1/auth/verify/{verify_token}", timeout=5.0)
    assert r_v.status_code == 200, r_v.text
    r_in = httpx.post(
        f"{GATEWAY_URL}/api/v1/auth/login",
        json={"email": email, "password": "Password123!"},
        timeout=5.0,
    )
    assert r_in.status_code == 200, r_in.text
    return uid, uname, r_in.json()["access_token"]


def _seed_listing(book_uid: str, seller_uid: str, seller_name: str, title: str, price_cents: int, stock: int) -> str:
    listing_uid = str(uuid4())
    _pg_exec(
        "bt3_inventory",
        "inventory_db",
        "BT3_INVENTORY_DB_PASSWORD",
        f"""
        INSERT INTO book_catalog_projection (book_uid, title, author, publisher, published_date, language, source_version)
        VALUES ('{book_uid}', '{title}', 'Author', 'Pub', '2025-01-01', 'zh', 1)
        ON CONFLICT (book_uid) DO NOTHING;
        INSERT INTO seller_projection (user_uid, username, is_verified, source_version)
        VALUES ('{seller_uid}', '{seller_name}', true, 1)
        ON CONFLICT (user_uid) DO NOTHING;
        INSERT INTO listings (uid, book_uid, seller_uid, price_cents, stock, reserved_stock, flash_stock, status)
        VALUES ('{listing_uid}', '{book_uid}', '{seller_uid}', {price_cents}, {stock}, 0, 0, 'ACTIVE');
        """,
    )
    return listing_uid


def _cleanup(listing_uids: list[str], book_uids: list[str], user_uids: list[str], extra_orders: list[str] | None = None) -> None:
    if extra_orders:
        in_o = ",".join(f"'{u}'" for u in extra_orders)
        _pg_exec(
            "bt3_order",
            "order_db",
            "BT3_ORDER_DB_PASSWORD",
            f"DELETE FROM saga_operations WHERE order_uid IN ({in_o}); DELETE FROM orders WHERE uid IN ({in_o});",
            check=False,
        )
        _pg_exec(
            "bt3_inventory",
            "inventory_db",
            "BT3_INVENTORY_DB_PASSWORD",
            f"DELETE FROM inventory_reservations WHERE order_uid IN ({in_o});",
            check=False,
        )
    if listing_uids:
        in_l = ",".join(f"'{u}'" for u in listing_uids)
        _pg_exec(
            "bt3_order",
            "order_db",
            "BT3_ORDER_DB_PASSWORD",
            f"DELETE FROM saga_operations WHERE listing_uid IN ({in_l}); "
            f"DELETE FROM orders WHERE uid IN (SELECT order_uid FROM order_items WHERE listing_uid IN ({in_l}));",
            check=False,
        )
        _pg_exec(
            "bt3_inventory",
            "inventory_db",
            "BT3_INVENTORY_DB_PASSWORD",
            f"DELETE FROM inventory_reservations WHERE listing_uid IN ({in_l}); DELETE FROM listings WHERE uid IN ({in_l});",
            check=False,
        )
    if book_uids:
        in_b = ",".join(f"'{u}'" for u in book_uids)
        _pg_exec(
            "bt3_inventory",
            "inventory_db",
            "BT3_INVENTORY_DB_PASSWORD",
            f"DELETE FROM book_catalog_projection WHERE book_uid IN ({in_b});",
            check=False,
        )
    if user_uids:
        in_u = ",".join(f"'{u}'" for u in user_uids)
        _pg_exec("bt3_inventory", "inventory_db", "BT3_INVENTORY_DB_PASSWORD", f"DELETE FROM seller_projection WHERE user_uid IN ({in_u});", check=False)
        _pg_exec("bt3_trade", "trade_db", "BT3_TRADE_DB_PASSWORD", f"DELETE FROM seller_projection WHERE user_uid IN ({in_u});", check=False)
        _pg_exec("bt3_auth", "auth_db", "BT3_AUTH_DB_PASSWORD", f"DELETE FROM users WHERE uid IN ({in_u});", check=False)


def test_payment_pivot_async_commit_idempotency_conflicts_and_broker_outage_recovery():
    """Verify Payment Pivot commits PAID synchronously even during RabbitMQ outage, enforces idempotency
    & conflict checks, and converges Inventory RESERVED -> COMMITTED automatically after broker restart.
    """
    seller_uid, seller_name, _ = _create_verified_user("p3")
    buyer_uid, _, buyer_tok = _create_verified_user("q3")
    book_uid = str(uuid4())
    tag = uuid4().hex[:6]
    listing_uid = _seed_listing(book_uid, seller_uid, seller_name, f"Pivot Book {tag}", 4500, 5)

    try:
        # 1. Create two orders (order1 qty=2, order2 qty=1 -> stock=2, reserved_stock=3).
        created = json.loads(
            _py_in(
                "booktrade-bt3-order-api-1",
                f"""
import httpx, json
from uuid import uuid4
bh = {{"Authorization": "Bearer {buyer_tok}"}}
r1 = httpx.post("http://order-api:8000/api/v1/orders/", headers={{**bh, "Idempotency-Key": f"piv1-{{uuid4().hex}}"}}, json={{"listing_uid": "{listing_uid}", "quantity": 2}}, timeout=5.0)
r2 = httpx.post("http://order-api:8000/api/v1/orders/", headers={{**bh, "Idempotency-Key": f"piv2-{{uuid4().hex}}"}}, json={{"listing_uid": "{listing_uid}", "quantity": 1}}, timeout=5.0)
assert r1.status_code == 201 and r2.status_code == 201, (r1.text, r2.text)
print(json.dumps({{"o1": r1.json(), "o2": r2.json()}}))
""",
            ).splitlines()[-1]
        )
        o1_uid = created["o1"]["uid"]
        o2_uid = created["o2"]["uid"]
        txn1 = f"txn-piv-{tag}-1"

        # 2. Stop RabbitMQ BEFORE payment to prove Pivot Transaction commits PAID synchronously with zero broker coupling!
        _run([*WSL, "docker", "stop", "booktrade-bt3-rabbitmq-1"])
        try:
            pay_check = json.loads(
                _py_in(
                    "booktrade-bt3-order-api-1",
                    f"""
import httpx, json, os
from uuid import UUID
from services.order.service import payment_signature
from services.order.schemas import SimulatedPaymentModel

secret = os.environ["SIMULATED_PAYMENT_SECRET"]
def sig(ouid, txn, amt):
    return payment_signature(SimulatedPaymentModel(order_uid=UUID(ouid), txn_id=txn, amount_cents=amt), secret)

# Wrong amount -> 409 payment_amount_mismatch
r_amt = httpx.post(
    "http://order-api:8000/api/v1/orders/payments/simulated",
    headers={{"X-Simulated-Payment-Signature": sig("{o1_uid}", "{txn1}-bad", 100)}},
    json={{"order_uid": "{o1_uid}", "txn_id": "{txn1}-bad", "amount_cents": 100}},
    timeout=5.0,
)
assert r_amt.status_code == 409 and r_amt.json()["error_code"] == "payment_amount_mismatch", r_amt.text

# Valid payment while RabbitMQ is DOWN -> immediate 200 PaymentReceipt PAID (NO PAYMENT_PROCESSING)!
r_pay = httpx.post(
    "http://order-api:8000/api/v1/orders/payments/simulated",
    headers={{"X-Simulated-Payment-Signature": sig("{o1_uid}", "{txn1}", 9000)}},
    json={{"order_uid": "{o1_uid}", "txn_id": "{txn1}", "amount_cents": 9000}},
    timeout=5.0,
)
assert r_pay.status_code == 200 and r_pay.json()["status"] == "PAID", r_pay.text

# Duplicate same txn_id + same order + same amount -> 200 idempotent receipt!
r_dup = httpx.post(
    "http://order-api:8000/api/v1/orders/payments/simulated",
    headers={{"X-Simulated-Payment-Signature": sig("{o1_uid}", "{txn1}", 9000)}},
    json={{"order_uid": "{o1_uid}", "txn_id": "{txn1}", "amount_cents": 9000}},
    timeout=5.0,
)
assert r_dup.status_code == 200 and r_dup.json()["txn_id"] == "{txn1}"

# Same txn_id reused on DIFFERENT order -> 409 payment_txn_conflict!
r_tconf = httpx.post(
    "http://order-api:8000/api/v1/orders/payments/simulated",
    headers={{"X-Simulated-Payment-Signature": sig("{o2_uid}", "{txn1}", 4500)}},
    json={{"order_uid": "{o2_uid}", "txn_id": "{txn1}", "amount_cents": 4500}},
    timeout=5.0,
)
assert r_tconf.status_code == 409 and r_tconf.json()["error_code"] == "payment_txn_conflict", r_tconf.text

# Different txn_id on ALREADY PAID order -> 409 order_state_conflict!
r_oconf = httpx.post(
    "http://order-api:8000/api/v1/orders/payments/simulated",
    headers={{"X-Simulated-Payment-Signature": sig("{o1_uid}", "{txn1}-other", 9000)}},
    json={{"order_uid": "{o1_uid}", "txn_id": "{txn1}-other", "amount_cents": 9000}},
    timeout=5.0,
)
assert r_oconf.status_code == 409 and r_oconf.json()["error_code"] == "order_state_conflict", r_oconf.text

# Buyer cancel on ALREADY PAID order -> 409 order_state_conflict!
r_canc = httpx.post(
    "http://order-api:8000/api/v1/orders/{o1_uid}/cancel",
    headers={{"Authorization": "Bearer {buyer_tok}"}},
    timeout=5.0,
)
assert r_canc.status_code == 409 and r_canc.json()["error_code"] == "order_state_conflict", r_canc.text
print(json.dumps({{"ok": True}}))
""",
                ).splitlines()[-1]
            )
            assert pay_check["ok"] is True
        finally:
            _run([*WSL, "docker", "start", "booktrade-bt3-rabbitmq-1"])
            for _ in range(40):
                st = _run(
                    [*WSL, "docker", "inspect", "-f", "{{.State.Health.Status}}", "booktrade-bt3-rabbitmq-1"],
                    check=False,
                ).stdout.strip()
                if st == "healthy":
                    break
                time.sleep(0.5)

        # Make due outbox eligible immediately after broker restarts so convergence is fast.
        _pg_exec(
            "bt3_order",
            "order_db",
            "BT3_ORDER_DB_PASSWORD",
            "UPDATE outbox_events SET available_at = now() - interval '1 second' WHERE status = 'PENDING';",
        )

        # 3. Wait for async CommitReservation -> Inventory COMMITTED -> Order reply COMPLETED/COMMITTED!
        converged = False
        for _ in range(60):
            s_state = _pg_exec(
                "bt3_order",
                "order_db",
                "BT3_ORDER_DB_PASSWORD",
                f"SELECT status || ':' || settlement_state FROM saga_operations WHERE order_uid = '{o1_uid}';",
            ).stdout.strip()
            r_state = _pg_exec(
                "bt3_inventory",
                "inventory_db",
                "BT3_INVENTORY_DB_PASSWORD",
                f"SELECT status FROM inventory_reservations WHERE order_uid = '{o1_uid}';",
            ).stdout.strip()
            if s_state == "COMPLETED:COMMITTED" and r_state == "COMMITTED":
                converged = True
                break
            time.sleep(0.3)
        assert converged, f"Async commit did not converge after RabbitMQ restart (saga={s_state}, res={r_state})"

        # Stock started 5 -> o1(2) committed, o2(1) still reserved -> stock=2, reserved_stock=1!
        stock_row = _pg_exec(
            "bt3_inventory",
            "inventory_db",
            "BT3_INVENTORY_DB_PASSWORD",
            f"SELECT stock || ':' || reserved_stock FROM listings WHERE uid = '{listing_uid}';",
        ).stdout.strip()
        assert stock_row == "2:1", f"Expected stock=2, reserved=1; got {stock_row}"
    finally:
        _run([*WSL, "docker", "start", "booktrade-bt3-rabbitmq-1"], check=False)
        _cleanup([listing_uid], [book_uid], [seller_uid, buyer_uid])


def test_payment_vs_cancel_concurrency_expiry_adjudication_and_inflight_cancel_tombstone():
    """Verify:
    1) High-concurrency Payment vs Cancel race on 4 orders -> strictly ONE winner per order, exact stock parity.
    2) 6-way concurrent buyer cancel -> stock returned ONLY ONCE.
    3) Order-owned automatic expiry -> expired payment 409 + worker cancels & releases stock ONCE.
    4) In-flight PROCESSING cancel -> cancel tombstone blocks late reservation 409 RESERVATION_CANCELLED.
    """
    seller_uid, seller_name, _ = _create_verified_user("r3")
    buyer_uid, _, buyer_tok = _create_verified_user("t3")
    book_uid = str(uuid4())
    tag = uuid4().hex[:6]
    # Initial stock = 10
    listing_uid = _seed_listing(book_uid, seller_uid, seller_name, f"Race Book {tag}", 3000, 10)
    extra_orders: list[str] = []

    try:
        # 1. Create 6 orders of qty=1 each (stock: 10 -> 4, reserved_stock: 0 -> 6).
        #    - 4 orders for concurrent Payment vs Cancel race
        #    - 1 order for 6-way concurrent cancel
        #    - 1 order for automatic expiry
        race_result = json.loads(
            _py_in(
                "booktrade-bt3-order-api-1",
                f"""
import asyncio, httpx, json, os
from uuid import UUID, uuid4
from services.order.service import payment_signature
from services.order.schemas import SimulatedPaymentModel

secret = os.environ["SIMULATED_PAYMENT_SECRET"]
def sig(ouid, txn, amt):
    return payment_signature(SimulatedPaymentModel(order_uid=UUID(ouid), txn_id=txn, amount_cents=amt), secret)

async def main():
    async with httpx.AsyncClient(base_url="http://order-api:8000", timeout=5.0) as client:
        bh = {{"Authorization": "Bearer {buyer_tok}"}}
        order_uids = []
        for i in range(6):
            r = await client.post("/api/v1/orders/", headers={{**bh, "Idempotency-Key": f"race-{{i}}-{{uuid4().hex}}"}}, json={{"listing_uid": "{listing_uid}", "quantity": 1}})
            assert r.status_code == 201, r.text
            order_uids.append(r.json()["uid"])

        # A) Payment vs Cancel concurrent race across first 4 orders
        race_outcomes = {{}}
        for idx, ouid in enumerate(order_uids[:4]):
            txn = f"txn-race-{tag}-{{idx}}"
            pay_body = {{"order_uid": ouid, "txn_id": txn, "amount_cents": 3000}}
            pay_hdr = {{"X-Simulated-Payment-Signature": sig(ouid, txn, 3000)}}
            resps = await asyncio.gather(
                client.post("/api/v1/orders/payments/simulated", headers=pay_hdr, json=pay_body),
                client.post(f"/api/v1/orders/{{ouid}}/cancel", headers=bh),
                client.post("/api/v1/orders/payments/simulated", headers=pay_hdr, json=pay_body),
                client.post(f"/api/v1/orders/{{ouid}}/cancel", headers=bh),
            )
            final_ord = (await client.get(f"/api/v1/orders/{{ouid}}", headers=bh)).json()
            assert final_ord["status"] in ("PAID", "CANCELLED"), final_ord
            if final_ord["status"] == "PAID":
                assert resps[0].status_code == 200 or resps[2].status_code == 200
                assert resps[1].status_code == 409 and resps[3].status_code == 409
            else:
                assert resps[1].status_code == 200 and resps[3].status_code == 200
                assert resps[0].status_code == 409 and resps[2].status_code == 409
            race_outcomes[ouid] = final_ord["status"]

        # B) 6-way concurrent cancel on order_uids[4]
        c_uid = order_uids[4]
        c_resps = await asyncio.gather(*[client.post(f"/api/v1/orders/{{c_uid}}/cancel", headers=bh) for _ in range(6)])
        assert all(r.status_code == 200 and r.json()["status"] == "CANCELLED" for r in c_resps)

        print(json.dumps({{"order_uids": order_uids, "race_outcomes": race_outcomes}}))

asyncio.run(main())
""",
            ).splitlines()[-1]
        )
        order_uids = race_result["order_uids"]
        race_outcomes = race_result["race_outcomes"]
        exp_uid = order_uids[5]

        # 2. Order-owned Expiry: backdate expires_at -> payment rejected 409 order_expired -> order-worker expires it!
        _pg_exec(
            "bt3_order",
            "order_db",
            "BT3_ORDER_DB_PASSWORD",
            f"UPDATE orders SET created_at = now() - interval '20 min', expires_at = now() - interval '5 sec' WHERE uid = '{exp_uid}';",
        )
        exp_pay = json.loads(
            _py_in(
                "booktrade-bt3-order-api-1",
                f"""
import httpx, json, os
from uuid import UUID
from services.order.service import payment_signature
from services.order.schemas import SimulatedPaymentModel
secret = os.environ["SIMULATED_PAYMENT_SECRET"]
txn = "txn-exp-{tag}"
sig = payment_signature(SimulatedPaymentModel(order_uid=UUID("{exp_uid}"), txn_id=txn, amount_cents=3000), secret)
r = httpx.post(
    "http://order-api:8000/api/v1/orders/payments/simulated",
    headers={{"X-Simulated-Payment-Signature": sig}},
    json={{"order_uid": "{exp_uid}", "txn_id": txn, "amount_cents": 3000}},
    timeout=5.0,
)
print(json.dumps({{"status_code": r.status_code, "body": r.json()}}))
""",
            ).splitlines()[-1]
        )
        assert exp_pay["status_code"] == 409
        assert exp_pay["body"]["error_code"] in ("order_expired", "order_state_conflict")

        # 3. In-flight PROCESSING buyer cancel -> cancel tombstone blocks late reserve RPC!
        inflight_oid = str(uuid4())
        extra_orders.append(inflight_oid)
        inflight_rid = _py_in(
            "booktrade-bt3-order-api-1",
            f'from uuid import UUID; from services.order.service import reservation_id_for_order; print(reservation_id_for_order(UUID("{inflight_oid}")))',
        ).splitlines()[-1]
        _pg_exec(
            "bt3_order",
            "order_db",
            "BT3_ORDER_DB_PASSWORD",
            f"""
            INSERT INTO saga_operations (
                saga_id, order_uid, reservation_id, kind, buyer_uid, idempotency_key,
                listing_uid, quantity, request_hash, status, step, settlement_state,
                attempts, next_retry_at
            ) VALUES (
                '{uuid4()}', '{inflight_oid}', '{inflight_rid}', 'ORDINARY_ORDER', '{buyer_uid}', 'k-if-canc-{tag}',
                '{listing_uid}', 2, '{'c'*64}', 'IN_FLIGHT', 'RESERVING', 'NONE',
                0, now() + interval '120 seconds'
            );
            """,
        )
        r_if = json.loads(
            _py_in(
                "booktrade-bt3-order-api-1",
                f'import httpx, json; r=httpx.post("http://order-api:8000/api/v1/orders/{inflight_oid}/cancel", headers={{"Authorization": "Bearer {buyer_tok}"}}, timeout=5.0); print(json.dumps({{"code": r.status_code, "body": r.json()}}))',
            ).splitlines()[-1]
        )
        assert r_if["code"] == 200

        # Wait until ALL 6 official orders + 1 in-flight cancel settle completely across Order <-> Inventory!
        all_settled = False
        for _ in range(80):
            pending_sagas = int(
                _pg_exec(
                    "bt3_order",
                    "order_db",
                    "BT3_ORDER_DB_PASSWORD",
                    f"SELECT count(*) FROM saga_operations WHERE listing_uid = '{listing_uid}' AND settlement_state NOT IN ('COMMITTED', 'RELEASED');",
                ).stdout.strip()
            )
            pending_res = int(
                _pg_exec(
                    "bt3_inventory",
                    "inventory_db",
                    "BT3_INVENTORY_DB_PASSWORD",
                    f"SELECT count(*) FROM inventory_reservations WHERE listing_uid = '{listing_uid}' AND status = 'RESERVED';",
                ).stdout.strip()
            )
            if pending_sagas == 0 and pending_res == 0:
                all_settled = True
                break
            time.sleep(0.3)
        assert all_settled, "Not all orders/sagas settled across Order <-> Inventory"

        # Late reserve RPC for the cancelled in-flight order MUST be blocked by cancel tombstone!
        late_check = json.loads(
            _py_in(
                "booktrade-bt3-order-api-1",
                f"""
import asyncio, json, os
from bt_common.http_client import InternalHTTPClient, TimeoutProfile
async def main():
    c = InternalHTTPClient(
        caller_service="order", target_service="inventory", base_url="http://inventory-api:8000",
        internal_secret=lambda: os.environ["INTERNAL_SERVICE_SECRET"],
        timeout=TimeoutProfile(connect=0.5, read=2.0, write=0.5, pool=0.5),
    )
    try:
        r = await c.post("/internal/v1/reservations", json_body={{
            "reservation_id": "{inflight_rid}",
            "order_uid": "{inflight_oid}",
            "buyer_uid": "{buyer_uid}",
            "listing_uid": "{listing_uid}",
            "quantity": 2,
        }})
        rec = (await c.get("/internal/v1/reconciliation")).json()
        print(json.dumps({{"late_code": r.status_code, "late_body": r.json(), "rec": rec}}))
    finally:
        await c.aclose()
asyncio.run(main())
""",
            ).splitlines()[-1]
        )
        assert late_check["late_code"] == 409
        assert late_check["late_body"]["error_code"] == "RESERVATION_CANCELLED"
        assert late_check["rec"]["ok"] is True, late_check["rec"]

        # Final exact stock conservation check: initial 10 - paid_count == final_stock, reserved_stock == 0!
        paid_count = sum(1 for st in race_outcomes.values() if st == "PAID")
        expected_stock = 10 - paid_count
        stock_row = _pg_exec(
            "bt3_inventory",
            "inventory_db",
            "BT3_INVENTORY_DB_PASSWORD",
            f"SELECT stock || ':' || reserved_stock FROM listings WHERE uid = '{listing_uid}';",
        ).stdout.strip()
        assert stock_row == f"{expected_stock}:0", f"Expected {expected_stock}:0 (paid={paid_count}), got {stock_row}"
    finally:
        _cleanup([listing_uid], [book_uid], [seller_uid, buyer_uid], extra_orders=extra_orders)
