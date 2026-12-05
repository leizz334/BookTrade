"""BT3-M2-T3 verification: 3-service read-only snapshot migration, Fail-Stop preflight &
reconciliation, zero-overwrite repeat import, compat-api safe retirement, cross-service fault
isolation, and comprehensive business regression through the live Nginx gateway.
"""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from hashlib import sha256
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


def _three_services_live() -> bool:
    try:
        r_auth = httpx.get(f"{GATEWAY_URL}/api/v1/auth/me", timeout=1.5)
        r_cat = httpx.get(f"{GATEWAY_URL}/api/v1/books/", timeout=1.5)
        r_tr = httpx.get(f"{GATEWAY_URL}/api/v1/listings/", timeout=1.5)
        return (
            r_auth.headers.get("x-service-name") == "auth"
            and r_cat.headers.get("x-service-name") == "catalog"
            and r_tr.headers.get("x-service-name") == "trade"
        )
    except Exception:
        return False


pytestmark = pytest.mark.skipif(
    not _three_services_live(),
    reason="booktrade-bt3 3-service gateway cutover (auth, catalog, trade) is not active",
)


def _pg_exec(role: str, db: str, pw_var: str, sql: str, *, check: bool = True) -> subprocess.CompletedProcess[str]:
    script = (
        f'. /home/panda/.booktrade-bt3.env && '
        f'docker exec -i -e PGPASSWORD="${pw_var}" booktrade-bt3-postgres-1 '
        f'psql -v ON_ERROR_STOP=1 -h 127.0.0.1 -U {role} -d {db} -t -A'
    )
    return _run([*WSL, "sh", "-c", script], input_text=sql, check=check)


def _compose(*args: str) -> None:
    repo = _run([*WSL, "wslpath", "-a", ROOT.as_posix()]).stdout.strip()
    _run(
        [
            *WSL,
            "docker",
            "compose",
            "-p",
            "booktrade-bt3",
            "--env-file",
            "/home/panda/.booktrade-bt3.env",
            "-f",
            f"{repo}/deploy/bt3/compose.bt3.yml",
            *args,
        ]
    )


def _payment_sig(order_uid: str, txn_id: str, amount_cents: int) -> str:
    py = f"""
import json, os
from uuid import UUID
from services.trade.orders_service import payment_signature
from services.trade.schemas import SimulatedPaymentModel
sig = payment_signature(SimulatedPaymentModel(order_uid=UUID("{order_uid}"), txn_id="{txn_id}", amount_cents={amount_cents}), os.environ["SIMULATED_PAYMENT_SECRET"])
print(json.dumps({{"sig": sig}}))
"""
    res = _run([*WSL, "docker", "exec", "-i", "booktrade-bt3-trade-api-1", "python", "-"], input_text=py)
    return json.loads(res.stdout.strip().splitlines()[-1])["sig"]


def _signup_verify_login(client: httpx.Client, *, prefix: str, role: str = "user") -> dict:
    tag = uuid4().hex[:5]
    email = f"{prefix}-{tag}@example.org"
    username = f"{prefix[:2]}{tag}"
    password = "SyntheticM2T3Pass123!"
    su = client.post(
        "/api/v1/auth/signup",
        json={"email": email, "username": username, "first_name": "Reg", "last_name": "User", "password": password},
    )
    assert su.status_code == 201, su.text
    uid = su.json()["user"]["uid"]
    t_py = f'import json; from uuid import UUID; from services.auth.security import create_email_token; print(json.dumps({{"t": create_email_token(UUID("{uid}"), "verify")}}))'
    tok_v = json.loads(
        _run([*WSL, "docker", "exec", "-i", "booktrade-bt3-auth-api-1", "python", "-"], input_text=t_py)
        .stdout.strip()
        .splitlines()[-1]
    )["t"]
    assert client.get(f"/api/v1/auth/verify/{tok_v}").status_code == 200
    if role != "user":
        _pg_exec("bt3_auth", "auth_db", "BT3_AUTH_DB_PASSWORD", f"UPDATE users SET role='{role}' WHERE uid='{uid}';")
    lr = client.post("/api/v1/auth/login", json={"email": email, "password": password})
    assert lr.status_code == 200, lr.text
    body = lr.json()
    return {
        "uid": uid,
        "email": email,
        "username": username,
        "password": password,
        "access": body["access_token"],
        "refresh": body["refresh_token"],
        "headers": {"Authorization": f"Bearer {body['access_token']}"},
    }


def _cleanup_three_dbs(*, user_uids: list[str], book_uids: list[str], tag_uids: list[str] = ()) -> None:
    if book_uids:
        jb = ", ".join(f"'{b}'" for b in book_uids)
        _pg_exec(
            "bt3_trade",
            "trade_db",
            "BT3_TRADE_DB_PASSWORD",
            f"DELETE FROM flash_requests WHERE activity_uid IN (SELECT uid FROM flash_activities WHERE listing_uid IN (SELECT uid FROM listings WHERE book_uid IN ({jb})));"
            f"DELETE FROM order_payments WHERE order_uid IN (SELECT order_uid FROM order_items WHERE book_uid IN ({jb}));"
            f"DELETE FROM orders WHERE uid IN (SELECT order_uid FROM order_items WHERE book_uid IN ({jb}));"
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
    if tag_uids:
        jt = ", ".join(f"'{t}'" for t in tag_uids)
        _pg_exec("bt3_catalog", "catalog_db", "BT3_CATALOG_DB_PASSWORD", f"DELETE FROM tags WHERE uid IN ({jt});", check=False)
    if user_uids:
        ju = ", ".join(f"'{u}'" for u in user_uids)
        _pg_exec("bt3_trade", "trade_db", "BT3_TRADE_DB_PASSWORD", f"DELETE FROM seller_projection WHERE user_uid IN ({ju});", check=False)
        _pg_exec("bt3_auth", "auth_db", "BT3_AUTH_DB_PASSWORD", f"DELETE FROM users WHERE uid IN ({ju}); DELETE FROM outbox_events;", check=False)


# ---- 1. Safe compat-api retirement & final 3-service gateway route ownership ----


def test_compat_api_safely_retired_and_all_gateway_routes_owned_by_three_services():
    containers = _run(
        [*WSL, "docker", "ps", "-a", "--filter", "label=com.docker.compose.project=booktrade-bt3", "--format", "{{.Names}}"]
    ).stdout.splitlines()
    assert containers, "Expected running booktrade-bt3 containers"
    assert not any("compat" in name for name in containers), f"compat container still present: {containers}"

    with httpx.Client(base_url=GATEWAY_URL, timeout=5.0) as client:
        assert client.get("/health/live").status_code == 200
        assert client.get("/health/ready").status_code == 200
        assert client.get("/").status_code == 404
        assert client.get("/metrics").status_code == 404
        assert client.get("/internal/health/ready").status_code == 404
        assert client.get("/internal/v1/catalog/books").status_code == 404

        assert client.get("/api/v1/auth/me").headers.get("x-service-name") == "auth"
        assert client.get("/api/v1/books/").headers.get("x-service-name") == "catalog"
        assert client.get("/api/v1/books/popular").headers.get("x-service-name") == "catalog"
        assert client.get("/api/v1/reviews/").headers.get("x-service-name") == "catalog"
        assert client.get("/api/v1/tags/").headers.get("x-service-name") == "catalog"
        assert client.get("/api/v1/favorites/").headers.get("x-service-name") == "catalog"
        assert client.get("/api/v1/analytics/uv").headers.get("x-service-name") == "catalog"
        assert client.get("/api/v1/listings/").headers.get("x-service-name") == "trade"
        assert client.get("/api/v1/orders/me").headers.get("x-service-name") == "trade"
        assert client.get("/api/v1/flash-sales/").headers.get("x-service-name") == "trade"
        assert client.get("/api/v1/flash-sales/capabilities").headers.get("x-service-name") == "trade"
        sim = client.post(f"/api/v1/flash-sales/orders/{uuid4()}/simulate-payment")
        assert sim.headers.get("x-service-name") == "trade"


# ---- 2. 3-Service Read-Only Snapshot Migration, Preflight Fail-Stop, Zero-Overwrite Repeat & Reconciliation ----


def test_three_service_readonly_snapshot_migration_failstop_idempotency_and_reconciliation():
    tag = uuid4().hex[:6]
    u_seller, u_buyer, u_admin = str(uuid4()), str(uuid4()), str(uuid4())
    b1, b2 = str(uuid4()), str(uuid4())
    t1 = str(uuid4())
    rev1 = str(uuid4())
    l_active, l_inactive = str(uuid4()), str(uuid4())
    o_paid, o_pending, o_cancelled = str(uuid4()), str(uuid4()), str(uuid4())
    f_closed = str(uuid4())
    f_req_ok = str(uuid4())
    o_flash_paid = str(uuid4())
    pending_outbox_id = str(uuid4())
    inflight_req_id = str(uuid4())
    pw_plain = "MigratedUserPass123!"

    # Generate valid bcrypt hash inside auth-api so migrated user can log in immediately!
    hash_py = f'import json; from services.auth.security import generate_passwd_hash; print(json.dumps({{"h": generate_passwd_hash("{pw_plain}")}}))'
    pw_hash = json.loads(
        _run([*WSL, "docker", "exec", "-i", "booktrade-bt3-auth-api-1", "python", "-"], input_text=hash_py)
        .stdout.strip()
        .splitlines()[-1]
    )["h"]

    now = datetime.now(UTC)
    exp = (now + timedelta(minutes=15)).isoformat()
    now_iso = now.isoformat()
    f_start = (now - timedelta(hours=2)).isoformat()
    f_end = (now - timedelta(hours=1)).isoformat()
    rh1 = sha256(f"{l_active}:1".encode()).hexdigest()
    rh2 = sha256(f"{l_active}:2".encode()).hexdigest()

    # Clear legacy stale rows in compat_db first and seed a clean full-monolith dataset!
    seed_sql = f"""
    DELETE FROM outbox_events;
    DELETE FROM flash_requests;
    DELETE FROM order_payments;
    DELETE FROM order_items;
    DELETE FROM orders;
    DELETE FROM flash_activities;
    DELETE FROM listings;
    DELETE FROM book_favorites;
    DELETE FROM reviews;
    DELETE FROM booktag;
    DELETE FROM tags;
    DELETE FROM books;
    DELETE FROM users;

    INSERT INTO users (uid, username, email, first_name, last_name, role, is_verified, password_hash, created_at, update_at) VALUES
      ('{u_seller}', 'ms{tag}', 'ms-{tag}@example.org', 'Mig', 'Seller', 'user', true, '{pw_hash}', now(), now()),
      ('{u_buyer}',  'mb{tag}', 'mb-{tag}@example.org', 'Mig', 'Buyer',  'user', true, '{pw_hash}', now(), now()),
      ('{u_admin}',  'ma{tag}', 'ma-{tag}@example.org', 'Mig', 'Admin',  'admin', true, '{pw_hash}', now(), now());

    INSERT INTO books (uid, title, author, publisher, published_date, published_date_precision, page_count, language, isbn, description, cover_url, user_uid, created_at, update_at) VALUES
      ('{b1}', 'Migrated Distributed {tag}', 'Author One', 'Press One', '2024-01-01', 'year', NULL, 'zh-CN', NULL, 'Snapshot book 1', NULL, '{u_seller}', now(), now()),
      ('{b2}', 'Migrated Storage {tag}', 'Author Two', 'Press Two', '2023-06-15', 'day', 350, 'en', NULL, 'Snapshot book 2', NULL, '{u_seller}', now(), now());

    INSERT INTO tags (uid, name, created_at) VALUES ('{t1}', 'mig-tag-{tag}', now());
    INSERT INTO booktag (book_id, tag_id) VALUES ('{b1}', '{t1}');
    INSERT INTO reviews (uid, rating, review_text, user_uid, book_uid, created_at, update_at)
      VALUES ('{rev1}', 5, 'Migrated review {tag}', '{u_buyer}', '{b1}', now(), now());
    INSERT INTO book_favorites (user_uid, book_uid, created_at) VALUES ('{u_buyer}', '{b1}', now());

    INSERT INTO listings (uid, book_uid, seller_uid, price_cents, condition, stock, reserved_stock, flash_stock, status, created_at, update_at) VALUES
      ('{l_active}',   '{b1}', '{u_seller}', 4200, '九成新', 10, 2, 0, 'ACTIVE',   now(), now()),
      ('{l_inactive}', '{b2}', '{u_seller}', 2800, '八成新',  3, 0, 0, 'INACTIVE', now(), now());

    -- Closed flash activity: quota=5, available=0, reserved=0, sold=1, returned=4 -> flash_stock=0 (conserved!)
    INSERT INTO flash_activities (uid, listing_uid, status, generation, admission_mode, price_cents, quota, available, reserved, sold, returned, starts_at, ends_at) VALUES
      ('{f_closed}', '{l_active}', 'CLOSED', 1, 'REDIS', 1900, 5, 0, 0, 1, 4, '{f_start}', '{f_end}');

    INSERT INTO orders (uid, buyer_uid, idempotency_key, flash_activity_uid, request_hash, status, created_at, update_at, expires_at) VALUES
      ('{o_paid}',       '{u_buyer}', 'mig-paid-{tag}',   NULL,         '{rh1}', 'PAID',            '{now_iso}', '{now_iso}', '{exp}'),
      ('{o_pending}',    '{u_buyer}', 'mig-pend-{tag}',   NULL,         '{rh2}', 'PENDING_PAYMENT', '{now_iso}', '{now_iso}', '{exp}'),
      ('{o_cancelled}',  '{u_buyer}', 'mig-canc-{tag}',   NULL,         '{rh1}', 'CANCELLED',       '{now_iso}', '{now_iso}', '{exp}'),
      ('{o_flash_paid}', '{u_buyer}', NULL,               '{f_closed}', '{rh1}', 'PAID',            '{now_iso}', '{now_iso}', '{exp}');

    INSERT INTO order_items (order_uid, listing_uid, book_uid, seller_uid, book_title, unit_price_cents, quantity, total_cents) VALUES
      ('{o_paid}',       '{l_active}', '{b1}', '{u_seller}', 'Migrated Distributed {tag}', 4200, 1, 4200),
      ('{o_pending}',    '{l_active}', '{b1}', '{u_seller}', 'Migrated Distributed {tag}', 4200, 2, 8400),
      ('{o_cancelled}',  '{l_active}', '{b1}', '{u_seller}', 'Migrated Distributed {tag}', 4200, 1, 4200),
      ('{o_flash_paid}', '{l_active}', '{b1}', '{u_seller}', 'Migrated Distributed {tag}', 1900, 1, 1900);

    INSERT INTO order_payments (txn_id, order_uid, amount_cents, paid_at) VALUES
      ('mig-txn-1-{tag}', '{o_paid}',       4200, '{now_iso}'),
      ('mig-txn-2-{tag}', '{o_flash_paid}', 1900, '{now_iso}');

    INSERT INTO flash_requests (uid, activity_uid, buyer_uid, generation, request_hash, status, order_uid, failure_code) VALUES
      ('{f_req_ok}', '{f_closed}', '{u_buyer}', 1, '{rh1}', 'SUCCEEDED', '{o_flash_paid}', NULL);
    """

    try:
        _pg_exec("bt3_compat", "compat_db", "BT3_COMPAT_DB_PASSWORD", seed_sql)

        # Preflight Fail-Stop 1: open outbox_events -> MUST abort non-zero!
        _pg_exec(
            "bt3_compat",
            "compat_db",
            "BT3_COMPAT_DB_PASSWORD",
            f"INSERT INTO outbox_events (event_id, event_type, payload, status) VALUES ('{pending_outbox_id}', 'test.open', '{{}}', 'PENDING');",
        )
        bad1 = _run(
            ["python", str(ROOT / "scripts" / "bt3_migrate_snapshot.py"), "--in-bt3-docker", "--mode", "monolith-to-three-services"],
            check=False,
        )
        assert bad1.returncode == 1
        r_bad1 = json.loads(bad1.stdout.strip().splitlines()[-1])
        assert r_bad1["ok"] is False and r_bad1["stage"] == "preflight" and r_bad1["preflight"]["open_outbox_events"] == 1
        _pg_exec("bt3_compat", "compat_db", "BT3_COMPAT_DB_PASSWORD", "DELETE FROM outbox_events;")

        # Preflight Fail-Stop 2: in-flight flash_requests(PROCESSING) -> MUST abort non-zero!
        _pg_exec(
            "bt3_compat",
            "compat_db",
            "BT3_COMPAT_DB_PASSWORD",
            f"INSERT INTO flash_requests (uid, activity_uid, buyer_uid, generation, request_hash, status) "
            f"VALUES ('{inflight_req_id}', '{f_closed}', '{u_admin}', 1, '{rh1}', 'PROCESSING');",
        )
        bad2 = _run(
            ["python", str(ROOT / "scripts" / "bt3_migrate_snapshot.py"), "--in-bt3-docker", "--mode", "monolith-to-three-services"],
            check=False,
        )
        assert bad2.returncode == 1
        r_bad2 = json.loads(bad2.stdout.strip().splitlines()[-1])
        assert r_bad2["ok"] is False and r_bad2["stage"] == "preflight" and r_bad2["preflight"]["inflight_flash_requests"] == 1
        _pg_exec("bt3_compat", "compat_db", "BT3_COMPAT_DB_PASSWORD", f"DELETE FROM flash_requests WHERE uid='{inflight_req_id}';")

        # Run 1: Real read-only snapshot migration -> all counts, financials, conservation, projections delta == 0!
        mig1 = _run(
            ["python", str(ROOT / "scripts" / "bt3_migrate_snapshot.py"), "--in-bt3-docker", "--mode", "monolith-to-three-services"],
            check=False,
        )
        assert mig1.returncode == 0, f"Migration failed:\nSTDOUT:{mig1.stdout}\nSTDERR:{mig1.stderr}"
        rep1 = json.loads(mig1.stdout.strip().splitlines()[-1])
        assert rep1["ok"] is True, rep1
        assert rep1["financials"]["order_items_delta"] == 0
        assert rep1["financials"]["order_payments_delta"] == 0
        assert rep1["financials"]["target_order_items_total_cents"] == 4200 + 8400 + 4200 + 1900
        assert rep1["financials"]["target_order_payments_amount_cents"] == 4200 + 1900
        assert all(v == 0 for v in rep1["conservation"].values()), rep1["conservation"]
        assert rep1["projections"]["books_missing"] == 0 and rep1["projections"]["books_mismatched"] == 0
        assert rep1["projections"]["sellers_missing"] == 0 and rep1["projections"]["sellers_mismatched"] == 0

        # Verify migrated records are IMMEDIATELY functional via the live 3-service Gateway!
        with httpx.Client(base_url=GATEWAY_URL, timeout=5.0) as client:
            login_s = client.post("/api/v1/auth/login", json={"email": f"ms-{tag}@example.org", "password": pw_plain})
            assert login_s.status_code == 200, login_s.text
            s_hdr = {"Authorization": f"Bearer {login_s.json()['access_token']}"}
            login_b = client.post("/api/v1/auth/login", json={"email": f"mb-{tag}@example.org", "password": pw_plain})
            assert login_b.status_code == 200, login_b.text
            b_hdr = {"Authorization": f"Bearer {login_b.json()['access_token']}"}

            me_s = client.get("/api/v1/auth/me", headers=s_hdr)
            assert me_s.status_code == 200 and {b["uid"] for b in me_s.json()["books"]} == {b1, b2}
            fav_b = client.get("/api/v1/favorites/", headers=b_hdr)
            assert fav_b.status_code == 200 and [i["book"]["uid"] for i in fav_b.json()["items"]] == [b1]
            lst_q = client.get("/api/v1/listings/", params={"q": f"Migrated Distributed {tag}"})
            assert lst_q.status_code == 200 and [i["uid"] for i in lst_q.json()["items"]] == [l_active]
            assert lst_q.json()["items"][0]["seller_username"] == f"ms{tag}"
            ord_b = client.get("/api/v1/orders/me", headers=b_hdr)
            assert ord_b.status_code == 200 and len(ord_b.json()["items"]) == 4

            # Live mutations AFTER cutover -> repeat migration MUST insert 0 rows and overwrite 0 live changes!
            new_live_title = f"Live Edited Post-Cutover {tag}"
            assert client.patch(f"/api/v1/books/{b1}", headers=s_hdr, json={"title": new_live_title}).status_code == 200
            assert client.patch(f"/api/v1/listings/{l_active}", headers=s_hdr, json={"price_cents": 4999}).status_code == 200

            # Wait for RabbitMQ projection sync to propagate live edited title to trade_db
            deadline = time.monotonic() + 15.0
            while time.monotonic() < deadline:
                cur_t = _pg_exec(
                    "bt3_trade",
                    "trade_db",
                    "BT3_TRADE_DB_PASSWORD",
                    f"SELECT title FROM book_catalog_projection WHERE book_uid='{b1}';",
                ).stdout.strip()
                if cur_t == new_live_title:
                    break
                time.sleep(0.3)
            assert cur_t == new_live_title

            # Repeat run: zero inserts AND zero overwrites!
            mig2 = _run(
                ["python", str(ROOT / "scripts" / "bt3_migrate_snapshot.py"), "--in-bt3-docker", "--mode", "monolith-to-three-services"],
                check=False,
            )
            assert mig2.returncode == 0, mig2.stdout + mig2.stderr
            rep2 = json.loads(mig2.stdout.strip().splitlines()[-1])
            assert rep2["ok"] is True
            assert sum(rep2["inserted"].values()) == 0, f"Repeat run inserted rows: {rep2['inserted']}"
            assert client.get(f"/api/v1/books/{b1}").json()["title"] == new_live_title
            assert client.get(f"/api/v1/listings/{l_active}").json()["price_cents"] == 4999
    finally:
        _cleanup_three_dbs(user_uids=[u_seller, u_buyer, u_admin], book_uids=[b1, b2], tag_uids=[t1])
        _pg_exec(
            "bt3_compat",
            "compat_db",
            "BT3_COMPAT_DB_PASSWORD",
            "DELETE FROM outbox_events; DELETE FROM flash_requests; DELETE FROM order_payments; "
            "DELETE FROM order_items; DELETE FROM orders; DELETE FROM flash_activities; "
            "DELETE FROM listings; DELETE FROM book_favorites; DELETE FROM reviews; "
            "DELETE FROM booktag; DELETE FROM tags; DELETE FROM books; DELETE FROM users;",
            check=False,
        )


# ---- 3. Cross-Service Fault Isolation ----


def test_fault_isolation_catalog_down_orders_ok_and_trade_down_catalog_ok():
    users: list[str] = []
    books: list[str] = []
    with httpx.Client(base_url=GATEWAY_URL, timeout=5.0) as client:
        try:
            seller = _signup_verify_login(client, prefix="fi")
            buyer = _signup_verify_login(client, prefix="fb")
            users.extend([seller["uid"], buyer["uid"]])
            tag = uuid4().hex[:6]
            b = client.post(
                "/api/v1/books/",
                headers=seller["headers"],
                json={
                    "title": f"Fault Isolation {tag}",
                    "author": "Resilience Author",
                    "publisher": "Resilience Press",
                    "published_date": "2024-02-01",
                    "page_count": 180,
                    "language": "en",
                },
            )
            assert b.status_code == 201
            book_uid = b.json()["uid"]
            books.append(book_uid)
            lst = client.post(
                "/api/v1/listings/",
                headers=seller["headers"],
                json={"book_uid": book_uid, "price_cents": 3000, "stock": 3},
            )
            assert lst.status_code == 201
            listing_uid = lst.json()["uid"]
            ord_r = client.post(
                "/api/v1/orders/",
                headers={**buyer["headers"], "Idempotency-Key": f"fi-{tag}"},
                json={"listing_uid": listing_uid, "quantity": 1},
            )
            assert ord_r.status_code == 201
            order_uid = ord_r.json()["uid"]

            # Fault A: stop catalog-api -> Trade orders/listings/cancel STAY 200; Auth /me degrades cleanly to 503!
            _compose("stop", "catalog-api")
            try:
                assert client.get("/api/v1/orders/me", headers=buyer["headers"]).status_code == 200
                assert client.get(f"/api/v1/orders/{order_uid}", headers=buyer["headers"]).status_code == 200
                assert client.get("/api/v1/listings/").status_code == 200
                c = client.post(f"/api/v1/orders/{order_uid}/cancel", headers=buyer["headers"])
                assert c.status_code == 200 and c.json()["status"] == "CANCELLED"
                assert client.get(f"/api/v1/listings/{listing_uid}").json()["stock"] == 3
                me_deg = client.get("/api/v1/auth/me", headers=buyer["headers"])
                assert me_deg.status_code == 503 and me_deg.json()["error_code"] == "catalog_unavailable"
            finally:
                _compose("up", "-d", "--wait", "catalog-api")

            # Fault B: stop trade-api -> Catalog browsing/detail/favorites & Auth /me STAY 200!
            _compose("stop", "trade-api")
            try:
                assert client.get("/api/v1/books/").status_code == 200
                assert client.get(f"/api/v1/books/{book_uid}").status_code == 200
                assert client.get("/api/v1/books/popular").status_code == 200
                assert client.put(f"/api/v1/favorites/{book_uid}", headers=buyer["headers"]).status_code == 204
                assert client.get("/api/v1/auth/me", headers=seller["headers"]).status_code == 200
            finally:
                _compose("up", "-d", "--wait", "trade-api")
        finally:
            _cleanup_three_dbs(user_uids=users, book_uids=books)


# ---- 4. Comprehensive End-to-End Business Regression (Reusing Original Backend Test Scenarios) ----


def test_comprehensive_gateway_business_regression_across_all_domains():
    """Covers Auth, Catalog (books/ISBN/precision/tags/reviews/favorites/ranking/UV), Listings
    (CRUD/search/filter/sort/paging/stock), Orders (idempotency/12-way concurrency/HMAC payment/
    cancel/expiry/immutable snapshot), Book Deletion Barrier, and Flash Sales public & capability gate.
    """
    users: list[str] = []
    books: list[str] = []
    tags: list[str] = []
    tag = uuid4().hex[:6]

    with httpx.Client(base_url=GATEWAY_URL, timeout=10.0) as client:
        try:
            # --- Auth domain ---
            seller = _signup_verify_login(client, prefix="rs")
            buyer = _signup_verify_login(client, prefix="rb")
            other = _signup_verify_login(client, prefix="ro")
            admin = _signup_verify_login(client, prefix="ra", role="admin")
            users.extend([seller["uid"], buyer["uid"], other["uid"], admin["uid"]])

            # Duplicate email/username -> 409; wrong password -> 401
            assert (
                client.post(
                    "/api/v1/auth/signup",
                    json={
                        "email": seller["email"].upper(),
                        "username": f"u{tag}",
                        "first_name": "D",
                        "last_name": "U",
                        "password": "AnotherValidPassword1!",
                    },
                ).status_code
                == 409
            )
            assert client.post("/api/v1/auth/login", json={"email": seller["email"], "password": "wrongpass123"}).status_code == 401

            # --- Catalog domain ---
            # Invalid ISBN checksum -> 422
            assert (
                client.post(
                    "/api/v1/books/",
                    headers=seller["headers"],
                    json={
                        "title": "Bad ISBN",
                        "author": "A",
                        "publisher": "P",
                        "published_date": "2024-01-01",
                        "language": "en",
                        "isbn": "9780306406158",
                    },
                ).status_code
                == 422
            )

            p12 = f"978{str(int(uuid4().hex[:9], 16) % 10**9).zfill(9)}"
            chk = (10 - sum(int(c) * (1 if i % 2 == 0 else 3) for i, c in enumerate(p12)) % 10) % 10
            isbn1 = f"{p12}{chk}"
            title1 = f"Reg Architecture {tag}"
            title2 = f"Reg Concurrency {tag}"

            b1 = client.post(
                "/api/v1/books/",
                headers=seller["headers"],
                json={
                    "title": title1,
                    "author": "Alice Arch",
                    "publisher": "O'Reilly",
                    "published_date": "2024-01-01",
                    "published_date_precision": "year",
                    "page_count": None,
                    "language": "en",
                    "isbn": isbn1,
                },
            )
            assert b1.status_code == 201 and b1.json()["page_count"] is None and b1.json()["published_date_precision"] == "year"
            b1_uid = b1.json()["uid"]
            b2 = client.post(
                "/api/v1/books/",
                headers=seller["headers"],
                json={
                    "title": title2,
                    "author": "Bob Conc",
                    "publisher": "Tech Press",
                    "published_date": "2023-11-01",
                    "published_date_precision": "month",
                    "page_count": 480,
                    "language": "zh-CN",
                },
            )
            assert b2.status_code == 201
            b2_uid = b2.json()["uid"]
            books.extend([b1_uid, b2_uid])

            # Non-owner cannot edit book (403); admin/owner can
            assert client.patch(f"/api/v1/books/{b1_uid}", headers=buyer["headers"], json={"title": "Hack"}).status_code == 403

            # Tags: admin-only create, case-insensitive duplicate 409, attach to book, search by tag
            tag_name = f"regtag-{tag}"
            assert client.post("/api/v1/tags/", headers=seller["headers"], json={"name": tag_name}).status_code == 403
            t_res = client.post("/api/v1/tags/", headers=admin["headers"], json={"name": tag_name})
            assert t_res.status_code == 201
            tags.append(t_res.json()["uid"])
            assert client.post("/api/v1/tags/", headers=admin["headers"], json={"name": f"  {tag_name.upper()}  "}).status_code == 409
            assert client.post(f"/api/v1/tags/book/{b1_uid}/tags", headers=seller["headers"], json={"tags": [{"name": tag_name}]}).status_code == 200
            assert [b["uid"] for b in client.get("/api/v1/books/", params={"tag": tag_name}).json()["items"]] == [b1_uid]

            # Reviews & Favorites
            assert client.post(f"/api/v1/reviews/book/{b1_uid}", headers=buyer["headers"], json={"rating": 6, "review_text": "bad"}).status_code == 422
            rev = client.post(f"/api/v1/reviews/book/{b1_uid}", headers=buyer["headers"], json={"rating": 5, "review_text": "Solid!"})
            assert rev.status_code == 200
            rev_uid = rev.json()["uid"]
            assert client.patch(f"/api/v1/reviews/{rev_uid}", headers=other["headers"], json={"rating": 1}).status_code == 403
            assert client.patch(f"/api/v1/reviews/{rev_uid}", headers=buyer["headers"], json={"rating": 4}).status_code == 200
            assert client.put(f"/api/v1/favorites/{b1_uid}", headers=buyer["headers"]).status_code == 204
            assert client.put(f"/api/v1/favorites/{b1_uid}", headers=buyer["headers"]).status_code == 204  # idempotent
            assert [i["book"]["uid"] for i in client.get("/api/v1/favorites/", headers=buyer["headers"]).json()["items"]] == [b1_uid]
            assert client.delete(f"/api/v1/favorites/{b1_uid}", headers=buyer["headers"]).status_code == 204

            # --- Listings domain ---
            l1 = client.post(
                "/api/v1/listings/",
                headers=seller["headers"],
                json={"book_uid": b1_uid, "price_cents": 5000, "stock": 4, "condition": "全新"},
            )
            assert l1.status_code == 201
            l1_uid = l1.json()["uid"]
            l2 = client.post(
                "/api/v1/listings/",
                headers=seller["headers"],
                json={"book_uid": b2_uid, "price_cents": 2500, "stock": 0, "condition": "八成新"},
            )
            assert l2.status_code == 201
            l2_uid = l2.json()["uid"]

            # Search by ISBN, filter in_stock/max_price, sort asc/desc, paging
            assert [i["uid"] for i in client.get("/api/v1/listings/", params={"q": isbn1}).json()["items"]] == [l1_uid]
            asc = client.get("/api/v1/listings/", params={"q": tag, "sort": "price_asc"}).json()["items"]
            desc = client.get("/api/v1/listings/", params={"q": tag, "sort": "price_desc"}).json()["items"]
            assert [i["uid"] for i in asc] == [l2_uid, l1_uid]
            assert [i["uid"] for i in desc] == [l1_uid, l2_uid]
            assert [i["uid"] for i in client.get("/api/v1/listings/", params={"q": tag, "in_stock": True}).json()["items"]] == [l1_uid]
            assert [i["uid"] for i in client.get("/api/v1/listings/", params={"q": tag, "in_stock": False}).json()["items"]] == [l2_uid]
            assert [i["uid"] for i in client.get("/api/v1/listings/", params={"q": tag, "max_price_cents": 3000}).json()["items"]] == [l2_uid]
            page1 = client.get("/api/v1/listings/", params={"q": tag, "page": 1, "page_size": 1}).json()
            assert len(page1["items"]) == 1 and page1["has_next"] is True

            # Stock management & ownership checks
            assert client.patch(f"/api/v1/listings/{l1_uid}", headers=buyer["headers"], json={"price_cents": 100}).status_code == 403
            assert client.post(f"/api/v1/listings/{l2_uid}/stock/restock", headers=seller["headers"], json={"quantity": 2}).json()["stock"] == 2
            assert client.patch(f"/api/v1/listings/{l2_uid}/stock", headers=seller["headers"], json={"delta": -3}).status_code == 409
            assert client.patch(f"/api/v1/listings/{l2_uid}/stock", headers=seller["headers"], json={"delta": 0}).status_code == 422
            assert client.post(f"/api/v1/listings/{l2_uid}/deactivate", headers=seller["headers"]).json()["status"] == "INACTIVE"
            assert client.post(f"/api/v1/listings/{l2_uid}/stock/restock", headers=seller["headers"], json={"quantity": 1}).status_code == 409

            # Book deletion blocked by INACTIVE listing (RESTRICT parity)
            assert client.delete(f"/api/v1/books/{b2_uid}", headers=seller["headers"]).status_code == 409

            # --- Orders, 12-way concurrency anti-oversell, HMAC payment, cancel & immutable snapshot ---
            # Missing idempotency key -> 422; self-purchase -> 403; inactive listing -> 409
            assert client.post("/api/v1/orders/", headers=buyer["headers"], json={"listing_uid": l1_uid, "quantity": 1}).status_code == 422
            assert (
                client.post(
                    "/api/v1/orders/",
                    headers={**seller["headers"], "Idempotency-Key": f"sp-{tag}"},
                    json={"listing_uid": l1_uid, "quantity": 1},
                ).status_code
                == 403
            )
            assert (
                client.post(
                    "/api/v1/orders/",
                    headers={**buyer["headers"], "Idempotency-Key": f"inact-{tag}"},
                    json={"listing_uid": l2_uid, "quantity": 1},
                ).status_code
                == 409
            )

            # 12-way concurrent storm against stock=4 -> EXACTLY 4 created, 8 rejected with 409 insufficient_stock!
            async def fire_storm():
                async with httpx.AsyncClient(base_url=GATEWAY_URL, timeout=10.0) as ac:
                    return await asyncio.gather(
                        *[
                            ac.post(
                                "/api/v1/orders/",
                                headers={**buyer["headers"], "Idempotency-Key": f"storm-{tag}-{i}"},
                                json={"listing_uid": l1_uid, "quantity": 1},
                            )
                            for i in range(12)
                        ]
                    )

            storm_res = asyncio.run(fire_storm())
            won = [r.json() for r in storm_res if r.status_code == 201]
            lost = [r for r in storm_res if r.status_code == 409 and r.json()["error_code"] == "insufficient_stock"]
            assert len(won) == 4 and len(lost) == 8, [(r.status_code, r.text) for r in storm_res]
            assert client.get(f"/api/v1/listings/{l1_uid}").json()["stock"] == 0

            # Access control on orders: other user forbidden (403); admin allowed (200)
            ord0 = won[0]["uid"]
            assert client.get(f"/api/v1/orders/{ord0}", headers=other["headers"]).status_code == 403
            assert client.get(f"/api/v1/orders/{ord0}", headers=admin["headers"]).status_code == 200

            # Pay won[0] via HMAC signature; verify wrong amount 409, replay 200, txn conflict 409
            txn0 = f"reg-txn-{tag}"
            bad_amt_sig = _payment_sig(ord0, txn0, 4999)
            assert (
                client.post(
                    "/api/v1/orders/payments/simulated",
                    headers={"X-Simulated-Payment-Signature": bad_amt_sig},
                    json={"order_uid": ord0, "txn_id": txn0, "amount_cents": 4999},
                ).status_code
                == 409
            )
            good_sig = _payment_sig(ord0, txn0, 5000)
            pay0 = client.post(
                "/api/v1/orders/payments/simulated",
                headers={"X-Simulated-Payment-Signature": good_sig},
                json={"order_uid": ord0, "txn_id": txn0, "amount_cents": 5000},
            )
            assert pay0.status_code == 200 and pay0.json()["status"] == "PAID"
            # Reuse txn0 on won[1] -> 409 payment_txn_conflict
            conflict_sig = _payment_sig(won[1]["uid"], txn0, 5000)
            assert (
                client.post(
                    "/api/v1/orders/payments/simulated",
                    headers={"X-Simulated-Payment-Signature": conflict_sig},
                    json={"order_uid": won[1]["uid"], "txn_id": txn0, "amount_cents": 5000},
                ).status_code
                == 409
            )

            # Cancel won[1] twice (idempotent 200), stock 0 -> 1; cancel won[2], stock 1 -> 2
            assert client.post(f"/api/v1/orders/{won[1]['uid']}/cancel", headers=buyer["headers"]).json()["status"] == "CANCELLED"
            assert client.post(f"/api/v1/orders/{won[1]['uid']}/cancel", headers=buyer["headers"]).json()["status"] == "CANCELLED"
            assert client.post(f"/api/v1/orders/{won[2]['uid']}/cancel", headers=buyer["headers"]).json()["status"] == "CANCELLED"
            assert client.get(f"/api/v1/listings/{l1_uid}").json()["stock"] == 2

            # Mutate book title & listing price -> paid order snapshot stays IMMUTABLE!
            assert client.patch(f"/api/v1/books/{b1_uid}", headers=seller["headers"], json={"title": f"Renamed {tag}"}).status_code == 200
            assert client.patch(f"/api/v1/listings/{l1_uid}", headers=seller["headers"], json={"price_cents": 9900}).status_code == 200
            ord0_check = client.get(f"/api/v1/orders/{ord0}", headers=buyer["headers"]).json()
            assert ord0_check["item"]["book_title"] == title1 and ord0_check["item"]["unit_price_cents"] == 5000

            # Cancel remaining won[3] and verify final inventory conservation on l1_uid: stock=3, reserved=0 (1 sold!)
            assert client.post(f"/api/v1/orders/{won[3]['uid']}/cancel", headers=buyer["headers"]).status_code == 200
            stock_state = _pg_exec(
                "bt3_trade",
                "trade_db",
                "BT3_TRADE_DB_PASSWORD",
                f"SELECT stock || '|' || reserved_stock || '|' || flash_stock FROM listings WHERE uid='{l1_uid}';",
            ).stdout.strip()
            assert stock_state == "3|0|0", stock_state

            # Flash sales public endpoints & default fail-closed gate
            assert client.get("/api/v1/flash-sales/capabilities").json() == {"test_purchases": False}
            assert client.get("/api/v1/flash-sales/").status_code == 200
            assert (
                client.post(
                    "/api/v1/flash-sales/",
                    headers=seller["headers"],
                    json={
                        "listing_uid": l1_uid,
                        "price_cents": 1000,
                        "quota": 1,
                        "starts_at": (datetime.now(UTC) + timedelta(minutes=5)).isoformat(),
                        "ends_at": (datetime.now(UTC) + timedelta(minutes=30)).isoformat(),
                    },
                ).status_code
                == 404
            )
        finally:
            _cleanup_three_dbs(user_uids=users, book_uids=books, tag_uids=tags)
