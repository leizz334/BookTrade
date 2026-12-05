"""BT3-M3-T1 verification: Inventory/Order split, isolated DBs & strict order constraints,
reservation ledger concurrency/idempotency/cancel-tombstone/async settlement, and trade_db split migration.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
import json
from pathlib import Path
import subprocess
from uuid import uuid4

import pytest

ROOT = Path(__file__).resolve().parents[2]
WSL = ["wsl.exe", "-d", "Ubuntu-24.04", "-u", "root", "--exec"]


def _run(cmd: list[str], *, check: bool = True, input_text: str | None = None) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        cmd,
        input=input_text,
        encoding="utf-8",
        errors="replace",
        capture_output=True,
        check=check,
    )


def _m3_containers_running() -> bool:
    out = _run(
        [*WSL, "docker", "ps", "--filter", "name=booktrade-bt3-inventory-api-1", "--format", "{{.Names}}"],
        check=False,
    ).stdout
    out2 = _run(
        [*WSL, "docker", "ps", "--filter", "name=booktrade-bt3-order-api-1", "--format", "{{.Names}}"],
        check=False,
    ).stdout
    return "booktrade-bt3-inventory-api-1" in out and "booktrade-bt3-order-api-1" in out2


pytestmark = pytest.mark.skipif(
    not _m3_containers_running(),
    reason="booktrade-bt3 inventory-api and order-api containers are not running",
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
        raise AssertionError(f"python in {container} failed ({res.returncode}):\nSTDOUT:\n{res.stdout}\nSTDERR:\n{res.stderr}")
    return res.stdout.strip()


def test_inventory_and_order_isolated_dbs_strict_order_constraints_and_workers_alive():
    # 1. Independent Alembic heads verified online in inventory_db and order_db.
    inv_ver = _pg_exec("bt3_inventory", "inventory_db", "BT3_INVENTORY_DB_PASSWORD", "SELECT version_num FROM alembic_version_inventory;").stdout.strip()
    ord_ver = _pg_exec("bt3_order", "order_db", "BT3_ORDER_DB_PASSWORD", "SELECT version_num FROM alembic_version_order;").stdout.strip()
    assert inv_ver == "bt3_inventory_0001"
    assert ord_ver == "bt3_order_0001"

    # 2. Cross-DB access strictly denied by PostgreSQL permissions.
    for role, db, pw_var in [
        ("bt3_inventory", "order_db", "BT3_INVENTORY_DB_PASSWORD"),
        ("bt3_order", "inventory_db", "BT3_ORDER_DB_PASSWORD"),
        ("bt3_inventory", "auth_db", "BT3_INVENTORY_DB_PASSWORD"),
        ("bt3_order", "catalog_db", "BT3_ORDER_DB_PASSWORD"),
    ]:
        denied = _pg_exec(role, db, pw_var, "SELECT 1;", check=False)
        assert denied.returncode != 0
        assert "permission denied" in denied.stderr.lower()

    # 3. order_db.orders MUST retain strict monolith/M2 constraints (no PROCESSING status, no NULL expires_at).
    bad_status = _pg_exec(
        "bt3_order",
        "order_db",
        "BT3_ORDER_DB_PASSWORD",
        f"INSERT INTO orders (uid, buyer_uid, idempotency_key, request_hash, status, created_at, update_at, expires_at) "
        f"VALUES ('{uuid4()}', '{uuid4()}', 'k-bad-st', '{'a'*64}', 'PROCESSING', now(), now(), now() + interval '15 min');",
        check=False,
    )
    assert bad_status.returncode != 0
    assert "ck_orders_status" in bad_status.stderr

    null_expiry = _pg_exec(
        "bt3_order",
        "order_db",
        "BT3_ORDER_DB_PASSWORD",
        f"INSERT INTO orders (uid, buyer_uid, idempotency_key, request_hash, status, created_at, update_at, expires_at) "
        f"VALUES ('{uuid4()}', '{uuid4()}', 'k-null-exp', '{'b'*64}', 'PENDING_PAYMENT', now(), now(), NULL);",
        check=False,
    )
    assert null_expiry.returncode != 0
    assert "null value in column" in null_expiry.stderr.lower()

    # 4. Private key absent from inventory & order containers; health & worker alive probes pass; M3 flash gate closed.
    for container, expected_svc in [
        ("booktrade-bt3-inventory-api-1", "inventory"),
        ("booktrade-bt3-order-api-1", "order"),
    ]:
        out = _py_in(
            container,
            """
import json, os
from urllib.request import urlopen
priv = os.path.exists('/run/secrets/auth_ed25519_private.pem')
pub = os.path.exists('/run/secrets/auth_ed25519_public.pem')
ready = json.loads(urlopen('http://127.0.0.1:8000/internal/health/ready', timeout=2).read())
print(json.dumps({'priv': priv, 'pub': pub, 'ready': ready}))
""",
        )
        info = json.loads(out.splitlines()[-1])
        assert info["priv"] is False
        assert info["pub"] is True
        assert info["ready"]["status"] == "ready"
        assert info["ready"]["service"] == expected_svc

    inv_caps = json.loads(
        _py_in(
            "booktrade-bt3-inventory-api-1",
            "from urllib.request import urlopen; print(urlopen('http://127.0.0.1:8000/api/v1/flash-sales/capabilities', timeout=2).read().decode())",
        ).splitlines()[-1]
    )
    assert inv_caps == {"test_purchases": False}

    inv_worker_metrics = _py_in(
        "booktrade-bt3-inventory-worker-1",
        "from urllib.request import urlopen; print(urlopen('http://127.0.0.1:9105/metrics', timeout=2).read().decode())",
    )
    assert "bt3_inventory_worker_alive 1.0" in inv_worker_metrics

    ord_worker_metrics = _py_in(
        "booktrade-bt3-order-worker-1",
        "from urllib.request import urlopen; print(urlopen('http://127.0.0.1:9106/metrics', timeout=2).read().decode())",
    )
    assert "bt3_order_worker_alive 1.0" in ord_worker_metrics


def test_reservation_ledger_concurrency_idempotency_tombstone_and_async_settlement():
    """Verify reservation ledger on live inventory-api + inventory-worker + RabbitMQ + order-worker."""
    book_uid = str(uuid4())
    seller_uid = str(uuid4())
    buyer_uid = str(uuid4())
    listing_uid = str(uuid4())
    tag = uuid4().hex[:8]

    # Seed isolated projection & listing directly in inventory_db (stock=3).
    _pg_exec(
        "bt3_inventory",
        "inventory_db",
        "BT3_INVENTORY_DB_PASSWORD",
        f"""
        INSERT INTO book_catalog_projection (book_uid, title, author, publisher, published_date, language, source_version)
        VALUES ('{book_uid}', 'M3 Ledger Book {tag}', 'Author', 'Pub', '2025-01-01', 'zh', 1);
        INSERT INTO seller_projection (user_uid, username, is_verified, source_version)
        VALUES ('{seller_uid}', 's{tag[:6]}', true, 1);
        INSERT INTO listings (uid, book_uid, seller_uid, price_cents, stock, reserved_stock, flash_stock, status)
        VALUES ('{listing_uid}', '{book_uid}', '{seller_uid}', 4200, 3, 0, 0, 'ACTIVE');
        """,
    )

    try:
        # Run concurrent reserve, same-ID race, cancel tombstone, commit/release idempotency & DLQ test via order-api -> inventory-api + RabbitMQ.
        driver = f"""
import asyncio, json, os
from uuid import UUID, uuid4
from bt_common.http_client import InternalHTTPClient, TimeoutProfile
from bt_common.messaging import (
    RabbitMQPublisher,
    ROUTING_COMMIT_RESERVATION,
    ROUTING_RELEASE_RESERVATION,
    build_envelope,
)

async def main():
    client = InternalHTTPClient(
        caller_service="order",
        target_service="inventory",
        base_url="http://inventory-api:8000",
        internal_secret=lambda: os.environ["INTERNAL_SERVICE_SECRET"],
        timeout=TimeoutProfile(connect=0.5, read=2.0, write=0.5, pool=0.5),
    )
    pub = RabbitMQPublisher(os.environ["RABBITMQ_URL"])
    listing_uid = "{listing_uid}"
    buyer_uid = "{buyer_uid}"

    try:
        # 1. Cancel tombstone BEFORE reservation: publish release_reservation for rid_tomb.
        rid_tomb = uuid4()
        oid_tomb = uuid4()
        env_tomb = build_envelope(
            event_type=ROUTING_RELEASE_RESERVATION,
            producer="order",
            aggregate_id=oid_tomb,
            kind="COMMAND",
            payload={{
                "reservation_id": str(rid_tomb),
                "order_uid": str(oid_tomb),
                "buyer_uid": buyer_uid,
                "listing_uid": listing_uid,
                "quantity": 1,
                "reason": "cancelled_before_reserve",
            }},
        )
        await pub.publish_envelope(env_tomb, routing_key=ROUTING_RELEASE_RESERVATION)

        # Wait until inventory-worker creates the cancel tombstone.
        tomb_ready = False
        for _ in range(40):
            r = await client.get(f"/internal/v1/reservations/{{rid_tomb}}")
            if r.status_code == 200 and r.json()["status"] == "RELEASED":
                tomb_ready = r.json()["cancel_tombstone"] is True
                break
            await asyncio.sleep(0.15)
        assert tomb_ready, "Cancel tombstone was not created by inventory-worker"

        # Late reserve with the tombstoned reservation_id MUST be rejected 409 RESERVATION_CANCELLED!
        r_late = await client.post(
            "/internal/v1/reservations",
            json_body={{
                "reservation_id": str(rid_tomb),
                "order_uid": str(oid_tomb),
                "buyer_uid": buyer_uid,
                "listing_uid": listing_uid,
                "quantity": 1,
            }},
        )
        assert r_late.status_code == 409 and r_late.json()["error_code"] == "RESERVATION_CANCELLED", r_late.text

        # 2. 6-way concurrent identical reservation_id race -> deducts stock ONLY ONCE!
        rid_same = uuid4()
        oid_same = uuid4()
        same_body = {{
            "reservation_id": str(rid_same),
            "order_uid": str(oid_same),
            "buyer_uid": buyer_uid,
            "listing_uid": listing_uid,
            "quantity": 1,
        }}
        same_resps = await asyncio.gather(*[client.post("/internal/v1/reservations", json_body=same_body) for _ in range(6)])
        assert all(r.status_code == 200 for r in same_resps), [r.status_code for r in same_resps]
        assert len({{r.json()["reservation_id"] for r in same_resps}}) == 1
        assert same_resps[0].json()["book_title"] == "M3 Ledger Book {tag}"

        # Mismatched params on same reservation_id -> 409 RESERVATION_PARAM_MISMATCH
        r_mismatch = await client.post("/internal/v1/reservations", json_body={{**same_body, "quantity": 2}})
        assert r_mismatch.status_code == 409 and r_mismatch.json()["error_code"] == "RESERVATION_PARAM_MISMATCH"

        # 3. 10-way concurrent distinct orders competing for remaining 2 units -> EXACTLY 2 succeed, 8 INSUFFICIENT_STOCK!
        distinct_pairs = [(uuid4(), uuid4()) for _ in range(10)]
        storm_resps = await asyncio.gather(*[
            client.post(
                "/internal/v1/reservations",
                json_body={{
                    "reservation_id": str(rid),
                    "order_uid": str(oid),
                    "buyer_uid": buyer_uid,
                    "listing_uid": listing_uid,
                    "quantity": 1,
                }},
            )
            for rid, oid in distinct_pairs
        ])
        winners = [r.json() for r in storm_resps if r.status_code == 200]
        losers = [r.json() for r in storm_resps if r.status_code == 409]
        assert len(winners) == 2, f"Expected 2 winners, got {{len(winners)}}"
        assert len(losers) == 8 and all(x["error_code"] == "INSUFFICIENT_STOCK" for x in losers)

        # 4. Async commit (sent TWICE with different message_ids -> idempotent!) on rid_same;
        #    Async release (sent TWICE with different message_ids -> idempotent!) on winners[0].
        w0_rid, w0_oid = UUID(winners[0]["reservation_id"]), UUID(winners[0]["order_uid"])
        for _ in range(2):
            await pub.publish_envelope(
                build_envelope(
                    event_type=ROUTING_COMMIT_RESERVATION,
                    producer="order",
                    aggregate_id=oid_same,
                    kind="COMMAND",
                    payload={{"reservation_id": str(rid_same), "order_uid": str(oid_same), "txn_id": "txn-m3-t1-1"}},
                ),
                routing_key=ROUTING_COMMIT_RESERVATION,
            )
            await pub.publish_envelope(
                build_envelope(
                    event_type=ROUTING_RELEASE_RESERVATION,
                    producer="order",
                    aggregate_id=w0_oid,
                    kind="COMMAND",
                    payload={{
                        "reservation_id": str(w0_rid),
                        "order_uid": str(w0_oid),
                        "buyer_uid": buyer_uid,
                        "listing_uid": listing_uid,
                        "quantity": 1,
                        "reason": "test_release",
                    }},
                ),
                routing_key=ROUTING_RELEASE_RESERVATION,
            )

        settled = False
        for _ in range(40):
            rc = await client.get(f"/internal/v1/reservations/{{rid_same}}")
            rr = await client.get(f"/internal/v1/reservations/{{w0_rid}}")
            if rc.status_code == 200 and rc.json()["status"] == "COMMITTED" and rr.status_code == 200 and rr.json()["status"] == "RELEASED":
                settled = True
                break
            await asyncio.sleep(0.15)
        assert settled, "Commit/Release commands did not settle in time"

        rec = (await client.get("/internal/v1/reconciliation")).json()
        assert rec["ok"] is True, rec
        print(json.dumps({{"ok": True, "w1_rid": winners[1]["reservation_id"], "rec": rec}}))
    finally:
        await pub.close()
        await client.aclose()

asyncio.run(main())
"""
        out = _py_in("booktrade-bt3-order-api-1", driver)
        result = json.loads(out.splitlines()[-1])
        assert result["ok"] is True

        # Verify exact final listing stock: started 3 -> reserved 3 (1 same + 2 winners) -> committed 1, released 1, still reserved 1!
        # So stock MUST be 1, reserved_stock MUST be 1!
        stock_row = _pg_exec(
            "bt3_inventory",
            "inventory_db",
            "BT3_INVENTORY_DB_PASSWORD",
            f"SELECT stock || ':' || reserved_stock || ':' || flash_stock FROM listings WHERE uid = '{listing_uid}';",
        ).stdout.strip()
        assert stock_row == "1:1:0", f"Expected stock=1, reserved=1, flash=0; got {stock_row}"
    finally:
        _pg_exec(
            "bt3_inventory",
            "inventory_db",
            "BT3_INVENTORY_DB_PASSWORD",
            f"""
            DELETE FROM inventory_reservations WHERE listing_uid = '{listing_uid}';
            DELETE FROM listings WHERE uid = '{listing_uid}';
            DELETE FROM book_catalog_projection WHERE book_uid = '{book_uid}';
            DELETE FROM seller_projection WHERE user_uid = '{seller_uid}';
            """,
        )


def test_trade_split_migration_failstop_zero_overwrite_and_reconciliation():
    """Verify trade_db -> inventory_db + order_db read-only snapshot migration, Fail-Stop preflight,
    idempotent zero-overwrite repeat, and 1:1 cross-service conservation reconciliation.
    """
    tag = uuid4().hex[:8]
    book_uid = str(uuid4())
    del_book_uid = str(uuid4())
    seller_uid = str(uuid4())
    buyer_uid = str(uuid4())
    listing_uid = str(uuid4())
    act_ready_uid = str(uuid4())
    ord_pending = str(uuid4())
    ord_paid = str(uuid4())
    ord_cancelled = str(uuid4())
    outbox_blocker = str(uuid4())
    freq_blocker = str(uuid4())
    txn_id = f"txn-split-{tag}"
    now = datetime.now(UTC)
    starts = (now + timedelta(hours=1)).isoformat()
    ends = (now + timedelta(hours=3)).isoformat()

    # Seed clean realistic dataset in trade_db:
    # Listing initial stock=10 -> 2 allocated to READY flash_activity (flash_stock=2),
    # 1 reserved for PENDING_PAYMENT order (reserved_stock=1), 2 sold in PAID order, 1 cancelled -> stock=5.
    _pg_exec(
        "bt3_trade",
        "trade_db",
        "BT3_TRADE_DB_PASSWORD",
        f"""
        INSERT INTO book_catalog_projection (book_uid, title, author, publisher, published_date, language, source_version, deletion_barrier)
        VALUES
          ('{book_uid}', 'Split Book {tag}', 'Author {tag}', 'Pub', '2024-06-01', 'zh', 2, false),
          ('{del_book_uid}', '<deleted>', '<deleted>', '<deleted>', '1970-01-01', 'und', 3, true);
        INSERT INTO seller_projection (user_uid, username, is_verified, source_version)
        VALUES ('{seller_uid}', 'ms{tag[:6]}', true, 2);
        INSERT INTO listings (uid, book_uid, seller_uid, price_cents, stock, reserved_stock, flash_stock, status)
        VALUES ('{listing_uid}', '{book_uid}', '{seller_uid}', 3500, 5, 1, 2, 'ACTIVE');
        INSERT INTO flash_activities (uid, listing_uid, status, generation, admission_mode, price_cents, quota, available, reserved, sold, returned, starts_at, ends_at)
        VALUES ('{act_ready_uid}', '{listing_uid}', 'READY', 1, 'REDIS', 2500, 2, 2, 0, 0, 0, '{starts}', '{ends}');
        INSERT INTO orders (uid, buyer_uid, idempotency_key, request_hash, status, created_at, update_at, expires_at)
        VALUES
          ('{ord_pending}', '{buyer_uid}', 'k-p-{tag}', '{'1'*64}', 'PENDING_PAYMENT', now(), now(), now() + interval '15 min'),
          ('{ord_paid}', '{buyer_uid}', 'k-d-{tag}', '{'2'*64}', 'PAID', now(), now(), now() + interval '15 min'),
          ('{ord_cancelled}', '{buyer_uid}', 'k-c-{tag}', '{'3'*64}', 'CANCELLED', now(), now(), now() + interval '15 min');
        INSERT INTO order_items (order_uid, listing_uid, book_uid, seller_uid, book_title, unit_price_cents, quantity, total_cents)
        VALUES
          ('{ord_pending}', '{listing_uid}', '{book_uid}', '{seller_uid}', 'Split Book {tag}', 3500, 1, 3500),
          ('{ord_paid}', '{listing_uid}', '{book_uid}', '{seller_uid}', 'Split Book {tag}', 3500, 2, 7000),
          ('{ord_cancelled}', '{listing_uid}', '{book_uid}', '{seller_uid}', 'Split Book {tag}', 3500, 1, 3500);
        INSERT INTO order_payments (txn_id, order_uid, amount_cents, paid_at)
        VALUES ('{txn_id}', '{ord_paid}', 7000, now());
        """,
    )

    try:
        # 1. Fail-Stop preflight gate #1: open outbox_events blocks migration.
        _pg_exec(
            "bt3_trade",
            "trade_db",
            "BT3_TRADE_DB_PASSWORD",
            f"INSERT INTO outbox_events (event_id, channel, event_type, payload, status) VALUES ('{outbox_blocker}', 'LOCAL_CELERY', 'flash.stock.return', '{{}}'::jsonb, 'PENDING');",
        )
        res_b1 = _run(
            ["conda", "run", "--no-capture-output", "-n", "booktrade", "python", "scripts/bt3_migrate_trade_split.py", "--via-docker"],
            check=False,
        )
        assert res_b1.returncode != 0
        assert json.loads(res_b1.stdout.strip().splitlines()[-1])["stage"] == "preflight"
        _pg_exec("bt3_trade", "trade_db", "BT3_TRADE_DB_PASSWORD", f"DELETE FROM outbox_events WHERE event_id = '{outbox_blocker}';")

        # 2. Fail-Stop preflight gate #2: in-flight flash_requests(PROCESSING) blocks migration.
        _pg_exec(
            "bt3_trade",
            "trade_db",
            "BT3_TRADE_DB_PASSWORD",
            f"INSERT INTO flash_requests (uid, activity_uid, buyer_uid, generation, request_hash, status) "
            f"VALUES ('{freq_blocker}', '{act_ready_uid}', '{buyer_uid}', 1, '{'9'*64}', 'PROCESSING');",
        )
        res_b2 = _run(
            ["conda", "run", "--no-capture-output", "-n", "booktrade", "python", "scripts/bt3_migrate_trade_split.py", "--via-docker"],
            check=False,
        )
        assert res_b2.returncode != 0
        assert json.loads(res_b2.stdout.strip().splitlines()[-1])["preflight"]["inflight_flash_requests"] >= 1
        _pg_exec("bt3_trade", "trade_db", "BT3_TRADE_DB_PASSWORD", f"DELETE FROM flash_requests WHERE uid = '{freq_blocker}';")

        # 3. Clean migration run -> exit 0, ok=True, all conservation & cross-DB parity checks pass!
        res_ok = _run(
            ["conda", "run", "--no-capture-output", "-n", "booktrade", "python", "scripts/bt3_migrate_trade_split.py", "--via-docker"],
        )
        data1 = json.loads(res_ok.stdout.strip().splitlines()[-1])
        assert data1["ok"] is True, data1
        assert data1["inserted"]["listings"] >= 1
        assert data1["inserted"]["orders"] >= 3
        assert data1["inserted"]["inventory_reservations"] >= 3
        assert data1["inserted"]["saga_operations"] >= 3
        assert data1["reconciliation"]["discrepancy_count"] == 0

        # 4. Zero-overwrite & zero-insert repeat run!
        _pg_exec(
            "bt3_inventory",
            "inventory_db",
            "BT3_INVENTORY_DB_PASSWORD",
            f"UPDATE listings SET price_cents = 9999 WHERE uid = '{listing_uid}';",
        )
        res_repeat = _run(
            ["conda", "run", "--no-capture-output", "-n", "booktrade", "python", "scripts/bt3_migrate_trade_split.py", "--via-docker"],
        )
        data2 = json.loads(res_repeat.stdout.strip().splitlines()[-1])
        assert data2["ok"] is True, data2
        assert all(v == 0 for v in data2["inserted"].values()), data2["inserted"]
        kept_price = _pg_exec(
            "bt3_inventory",
            "inventory_db",
            "BT3_INVENTORY_DB_PASSWORD",
            f"SELECT price_cents FROM listings WHERE uid = '{listing_uid}';",
        ).stdout.strip()
        assert kept_price == "9999"
    finally:
        for role, db, pw in [("bt3_trade", "trade_db", "BT3_TRADE_DB_PASSWORD")]:
            _pg_exec(
                role,
                db,
                pw,
                f"""
                DELETE FROM order_payments WHERE txn_id = '{txn_id}';
                DELETE FROM order_items WHERE order_uid IN ('{ord_pending}', '{ord_paid}', '{ord_cancelled}');
                DELETE FROM orders WHERE uid IN ('{ord_pending}', '{ord_paid}', '{ord_cancelled}');
                DELETE FROM flash_requests WHERE uid = '{freq_blocker}';
                DELETE FROM flash_activities WHERE uid = '{act_ready_uid}';
                DELETE FROM listings WHERE uid = '{listing_uid}';
                DELETE FROM book_catalog_projection WHERE book_uid IN ('{book_uid}', '{del_book_uid}');
                DELETE FROM seller_projection WHERE user_uid = '{seller_uid}';
                DELETE FROM outbox_events WHERE event_id = '{outbox_blocker}';
                """,
                check=False,
            )
        _pg_exec(
            "bt3_inventory",
            "inventory_db",
            "BT3_INVENTORY_DB_PASSWORD",
            f"""
            DELETE FROM inventory_reservations WHERE order_uid IN ('{ord_pending}', '{ord_paid}', '{ord_cancelled}');
            DELETE FROM flash_activities WHERE uid = '{act_ready_uid}';
            DELETE FROM listings WHERE uid = '{listing_uid}';
            DELETE FROM book_catalog_projection WHERE book_uid IN ('{book_uid}', '{del_book_uid}');
            DELETE FROM seller_projection WHERE user_uid = '{seller_uid}';
            """,
            check=False,
        )
        _pg_exec(
            "bt3_order",
            "order_db",
            "BT3_ORDER_DB_PASSWORD",
            f"""
            DELETE FROM saga_operations WHERE order_uid IN ('{ord_pending}', '{ord_paid}', '{ord_cancelled}');
            DELETE FROM order_payments WHERE txn_id = '{txn_id}';
            DELETE FROM order_items WHERE order_uid IN ('{ord_pending}', '{ord_paid}', '{ord_cancelled}');
            DELETE FROM orders WHERE uid IN ('{ord_pending}', '{ord_paid}', '{ord_cancelled}');
            """,
            check=False,
        )
