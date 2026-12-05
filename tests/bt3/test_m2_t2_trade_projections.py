"""BT3-M2-T2 verification: Trade Service (trade_db), versioned Book/Seller read projections,
RabbitMQ Inbox sync, out-of-order/barrier immunity, overlap-safe rebuild & reconciliation,
listings search/filter/sort/paging, orders/payments/expiry/concurrency, and flash-sale Lua+Stream.
"""

from __future__ import annotations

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


def _trade_service_live() -> bool:
    try:
        r = _run([*WSL, "docker", "inspect", "-f", "{{.State.Health.Status}}", "booktrade-bt3-trade-api-1"], check=False)
        w = _run(
            [*WSL, "docker", "inspect", "-f", "{{.State.Health.Status}}", "booktrade-bt3-trade-worker-1"],
            check=False,
        )
        return r.returncode == 0 and r.stdout.strip() == "healthy" and w.returncode == 0 and w.stdout.strip() == "healthy"
    except Exception:
        return False


pytestmark = pytest.mark.skipif(
    not _trade_service_live(),
    reason="booktrade-bt3 trade-api / trade-worker are not running and healthy",
)


def _pg_exec(role: str, db: str, pw_var: str, sql: str, *, check: bool = True) -> subprocess.CompletedProcess[str]:
    script = (
        f'. /home/panda/.booktrade-bt3.env && '
        f'docker exec -i -e PGPASSWORD="${pw_var}" booktrade-bt3-postgres-1 '
        f'psql -v ON_ERROR_STOP=1 -h 127.0.0.1 -U {role} -d {db} -t -A'
    )
    return _run([*WSL, "sh", "-c", script], input_text=sql, check=check)


def _exec_in_trade_worker(py_code: str) -> dict:
    res = _run(
        [*WSL, "docker", "exec", "-i", "booktrade-bt3-trade-worker-1", "python", "-"],
        input_text=py_code,
        check=False,
    )
    assert res.returncode == 0, f"trade-worker script failed:\nSTDOUT:\n{res.stdout}\nSTDERR:\n{res.stderr}"
    lines = [line.strip() for line in res.stdout.splitlines() if line.strip()]
    assert lines, f"No JSON output. STDERR:\n{res.stderr}"
    return json.loads(lines[-1])


def _signup_and_login(client: httpx.Client, *, prefix: str, role: str = "user") -> dict:
    tag = uuid4().hex[:5]
    email = f"{prefix}-{tag}@example.org"
    username = f"{prefix[:2]}{tag}"
    password = "SyntheticTradePass123!"
    su = client.post(
        "/api/v1/auth/signup",
        json={"email": email, "username": username, "first_name": "Trade", "last_name": "User", "password": password},
    )
    assert su.status_code == 201, su.text
    uid = su.json()["user"]["uid"]
    # Trigger real Auth verification flow or update via SQL + bump profile_version via verify token?
    # Using Auth's internal mark_verified via real email token ensures user.upserted.v1 v2 is emitted via Outbox!
    token_script = f"""
import json
from uuid import UUID
from services.auth.security import create_email_token
print(json.dumps({{"token": create_email_token(UUID("{uid}"), "verify")}}))
"""
    t_res = _run(
        [*WSL, "docker", "exec", "-i", "booktrade-bt3-auth-api-1", "python", "-"],
        input_text=token_script,
    )
    verify_token = json.loads(t_res.stdout.strip().splitlines()[-1])["token"]
    vr = client.get(f"/api/v1/auth/verify/{verify_token}")
    assert vr.status_code == 200, vr.text
    if role != "user":
        _pg_exec(
            "bt3_auth",
            "auth_db",
            "BT3_AUTH_DB_PASSWORD",
            f"UPDATE users SET role = '{role}' WHERE uid = '{uid}';",
        )
    tok = client.post("/api/v1/auth/login", json={"email": email, "password": password}).json()["access_token"]
    return {"uid": uid, "email": email, "username": username, "token": tok, "headers": {"Authorization": f"Bearer {tok}"}}


def _cleanup(*, user_uids: list[str], book_uids: list[str]) -> None:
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
    if user_uids:
        ju = ", ".join(f"'{u}'" for u in user_uids)
        _pg_exec(
            "bt3_trade",
            "trade_db",
            "BT3_TRADE_DB_PASSWORD",
            f"DELETE FROM seller_projection WHERE user_uid IN ({ju});",
            check=False,
        )
        _pg_exec(
            "bt3_auth",
            "auth_db",
            "BT3_AUTH_DB_PASSWORD",
            f"DELETE FROM users WHERE uid IN ({ju}); DELETE FROM outbox_events;",
            check=False,
        )


def test_projection_event_sync_monotonic_version_barrier_and_overlap_safe_rebuild():
    """Verify live RabbitMQ projection sync, out-of-order rejection, barrier immunity, rebuild/reconcile & overlap safety."""
    users: list[str] = []
    books: list[str] = []
    with httpx.Client(base_url=GATEWAY_URL, timeout=5.0) as client:
        try:
            seller = _signup_and_login(client, prefix="pr")
            users.append(seller["uid"])

            # 1. Wait for Auth -> RabbitMQ -> Trade seller_projection sync (signup v1 -> verify v2)
            deadline = time.monotonic() + 15.0
            seller_row = ""
            while time.monotonic() < deadline:
                seller_row = _pg_exec(
                    "bt3_trade",
                    "trade_db",
                    "BT3_TRADE_DB_PASSWORD",
                    f"SELECT username || '|' || is_verified || '|' || source_version FROM seller_projection WHERE user_uid = '{seller['uid']}';",
                ).stdout.strip()
                if seller_row == f"{seller['username']}|true|2":
                    break
                time.sleep(0.3)
            assert seller_row == f"{seller['username']}|true|2", f"Seller projection did not sync v2: {seller_row!r}"

            # 2. Create book in Catalog -> RabbitMQ -> Trade book_catalog_projection (v1), then PATCH -> v2!
            tag = uuid4().hex[:6]
            v1_title = f"Projection Alpha {tag}"
            v2_title = f"Projection Beta {tag}"
            v3_title = f"Projection Gamma {tag}"
            cb = client.post(
                "/api/v1/books/",
                headers=seller["headers"],
                json={
                    "title": v1_title,
                    "author": "Proj Author",
                    "publisher": "Proj Press",
                    "published_date": "2024-05-01",
                    "page_count": 320,
                    "language": "en",
                },
            )
            assert cb.status_code == 201, cb.text
            book_uid = cb.json()["uid"]
            books.append(book_uid)

            ub = client.patch(f"/api/v1/books/{book_uid}", headers=seller["headers"], json={"title": v2_title})
            assert ub.status_code == 200, ub.text

            deadline = time.monotonic() + 15.0
            proj_state = ""
            while time.monotonic() < deadline:
                proj_state = _pg_exec(
                    "bt3_trade",
                    "trade_db",
                    "BT3_TRADE_DB_PASSWORD",
                    f"SELECT title || '|' || source_version || '|' || deletion_barrier FROM book_catalog_projection WHERE book_uid = '{book_uid}';",
                ).stdout.strip()
                if proj_state == f"{v2_title}|2|false":
                    break
                time.sleep(0.3)
            assert proj_state == f"{v2_title}|2|false", f"Book projection did not sync v2: {proj_state!r}"

            # 3. Out-of-order late event protection (v1 arriving AFTER v2 must NOT overwrite v2!)
            ooo_script = f"""
import asyncio, json, os, time
from uuid import UUID
from bt_common.messaging import ROUTING_BOOK_UPSERTED, ROUTING_USER_UPSERTED, RabbitMQPublisher, build_envelope

async def main():
    pub = RabbitMQPublisher(os.environ["RABBITMQ_URL"], publish_timeout=3.0)
    try:
        stale_book = build_envelope(
            event_type=ROUTING_BOOK_UPSERTED,
            producer="catalog",
            aggregate_id=UUID("{book_uid}"),
            aggregate_version=1,
            payload={{
                "book_uid": "{book_uid}",
                "title": "STALE-V1-SHOULD-NOT-WIN",
                "author": "Stale",
                "publisher": "Stale",
                "published_date": "2024-05-01",
                "published_date_precision": "day",
                "page_count": 100,
                "language": "en",
                "source_version": 1,
            }},
        )
        stale_user = build_envelope(
            event_type=ROUTING_USER_UPSERTED,
            producer="auth",
            aggregate_id=UUID("{seller['uid']}"),
            aggregate_version=1,
            payload={{
                "user_uid": "{seller['uid']}",
                "username": "STALE_USER",
                "is_verified": False,
                "is_active": True,
                "source_version": 1,
            }},
        )
        await pub.publish_envelope(stale_book, routing_key=ROUTING_BOOK_UPSERTED)
        await pub.publish_envelope(stale_user, routing_key=ROUTING_USER_UPSERTED)
        print(json.dumps({{"book_msg": str(stale_book.message_id), "user_msg": str(stale_user.message_id)}}))
    finally:
        await pub.close()

asyncio.run(main())
"""
            sent_ids = _exec_in_trade_worker(ooo_script)
            # Wait until trade-worker's Inbox records BOTH stale messages, then verify zero regression!
            deadline = time.monotonic() + 10.0
            while time.monotonic() < deadline:
                cnt = _pg_exec(
                    "bt3_trade",
                    "trade_db",
                    "BT3_TRADE_DB_PASSWORD",
                    f"SELECT count(*) FROM inbox_messages WHERE message_id IN ('{sent_ids['book_msg']}', '{sent_ids['user_msg']}');",
                ).stdout.strip()
                if cnt == "2":
                    break
                time.sleep(0.2)
            assert cnt == "2"

            after_ooo_book = _pg_exec(
                "bt3_trade",
                "trade_db",
                "BT3_TRADE_DB_PASSWORD",
                f"SELECT title || '|' || source_version FROM book_catalog_projection WHERE book_uid = '{book_uid}';",
            ).stdout.strip()
            after_ooo_user = _pg_exec(
                "bt3_trade",
                "trade_db",
                "BT3_TRADE_DB_PASSWORD",
                f"SELECT username || '|' || is_verified || '|' || source_version FROM seller_projection WHERE user_uid = '{seller['uid']}';",
            ).stdout.strip()
            assert after_ooo_book == f"{v2_title}|2", f"Stale book event overwrote newer version: {after_ooo_book}"
            assert after_ooo_user == f"{seller['username']}|true|2", f"Stale user event overwrote newer version: {after_ooo_user}"

            # 4. Overlap-safe rebuild proof: snapshot taken at v2, live event advances to v3, old v2 snapshot must NOT overwrite v3!
            # Also corrupt another copy / delete seller row -> verify CLI reconcile catches diffs and rebuild fixes!
            ub3 = client.patch(f"/api/v1/books/{book_uid}", headers=seller["headers"], json={"title": v3_title})
            assert ub3.status_code == 200, ub3.text
            deadline = time.monotonic() + 15.0
            while time.monotonic() < deadline:
                cur = _pg_exec(
                    "bt3_trade",
                    "trade_db",
                    "BT3_TRADE_DB_PASSWORD",
                    f"SELECT title || '|' || source_version FROM book_catalog_projection WHERE book_uid = '{book_uid}';",
                ).stdout.strip()
                if cur == f"{v3_title}|3":
                    break
                time.sleep(0.3)
            assert cur == f"{v3_title}|3"

            overlap_script = f"""
import asyncio, json, os
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from bt_common.http_client import InternalHTTPClient
from services.trade.config import get_settings
from services.trade.projections import rebuild_projections

async def main():
    s = get_settings()
    engine = create_async_engine(s.DATABASE_URL, pool_size=2, max_overflow=0)
    sessions = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
    c_client = InternalHTTPClient(caller_service="trade", target_service="catalog", base_url=s.CATALOG_INTERNAL_BASE_URL, internal_secret=lambda: s.INTERNAL_SERVICE_SECRET)
    a_client = InternalHTTPClient(caller_service="trade", target_service="auth", base_url=s.AUTH_INTERNAL_BASE_URL, internal_secret=lambda: s.INTERNAL_SERVICE_SECRET)
    try:
        old_v2_snapshot = [{{
            "uid": "{book_uid}",
            "title": "OLD-SNAPSHOT-V2-MUST-NOT-OVERWRITE-V3",
            "author": "Proj Author",
            "publisher": "Proj Press",
            "published_date": "2024-05-01",
            "published_date_precision": "day",
            "page_count": 320,
            "language": "en",
            "catalog_version": 2,
        }}]
        res = await rebuild_projections(
            sessions,
            catalog_client=c_client,
            auth_client=a_client,
            reconcile_deletes=False,
            books_snapshot=old_v2_snapshot,
            users_snapshot=[],
        )
        print(json.dumps(res))
    finally:
        await c_client.aclose()
        await a_client.aclose()
        await engine.dispose()

asyncio.run(main())
"""
            _exec_in_trade_worker(overlap_script)
            after_overlap = _pg_exec(
                "bt3_trade",
                "trade_db",
                "BT3_TRADE_DB_PASSWORD",
                f"SELECT title || '|' || source_version FROM book_catalog_projection WHERE book_uid = '{book_uid}';",
            ).stdout.strip()
            assert after_overlap == f"{v3_title}|3", f"Stale rebuild snapshot overwrote v3: {after_overlap}"

            # 5. Corrupt local projection + remove seller projection -> CLI reconcile fails (exit 1) -> CLI rebuild -> reconcile passes (exit 0)!
            _pg_exec(
                "bt3_trade",
                "trade_db",
                "BT3_TRADE_DB_PASSWORD",
                f"UPDATE book_catalog_projection SET title = 'CORRUPTED-LOCAL' WHERE book_uid = '{book_uid}';"
                f"DELETE FROM seller_projection WHERE user_uid = '{seller['uid']}';",
            )
            rec_bad = _run(
                [*WSL, "docker", "exec", "booktrade-bt3-trade-worker-1", "python", "-m", "services.trade.projections_cli", "reconcile"],
                check=False,
            )
            assert rec_bad.returncode == 1
            bad_report = json.loads(rec_bad.stdout.strip().splitlines()[-1])
            assert bad_report["ok"] is False
            assert bad_report["books"]["mismatched_count"] >= 1
            assert bad_report["sellers"]["missing_count"] >= 1

            reb = _run(
                [*WSL, "docker", "exec", "booktrade-bt3-trade-worker-1", "python", "-m", "services.trade.projections_cli", "rebuild"],
            )
            assert reb.returncode == 0

            rec_ok = _run(
                [*WSL, "docker", "exec", "booktrade-bt3-trade-worker-1", "python", "-m", "services.trade.projections_cli", "reconcile"],
            )
            assert rec_ok.returncode == 0
            ok_report = json.loads(rec_ok.stdout.strip().splitlines()[-1])
            assert ok_report["ok"] is True, ok_report

            # 6. Deletion barrier + late high-version book.upserted.v1 NEVER resurrects deleted book!
            barrier_script = f"""
import asyncio, json, os, time
from uuid import UUID
from bt_common.http_client import InternalHTTPClient
from bt_common.messaging import ROUTING_BOOK_UPSERTED, RabbitMQPublisher, build_envelope
from services.trade.config import get_settings

async def main():
    s = get_settings()
    # Call Trade's internal delete-check endpoint directly (HMAC-authenticated as catalog)
    t_client = InternalHTTPClient(caller_service="catalog", target_service="trade", base_url="http://trade-api:8000", internal_secret=lambda: s.INTERNAL_SERVICE_SECRET)
    pub = RabbitMQPublisher(os.environ["RABBITMQ_URL"], publish_timeout=3.0)
    try:
        r = await t_client.post(
            "/internal/v1/catalog-barriers/books/{book_uid}/delete-check",
            json_body={{"catalog_version": 4}},
        )
        assert r.status_code == 200, r.text
        # Send late event with huge source_version=99 -> MUST NOT clear deletion_barrier!
        zombie = build_envelope(
            event_type=ROUTING_BOOK_UPSERTED,
            producer="catalog",
            aggregate_id=UUID("{book_uid}"),
            aggregate_version=99,
            payload={{
                "book_uid": "{book_uid}",
                "title": "ZOMBIE-RESURRECT",
                "author": "Ghost",
                "publisher": "Ghost",
                "published_date": "2024-05-01",
                "published_date_precision": "day",
                "page_count": 100,
                "language": "en",
                "source_version": 99,
            }},
        )
        await pub.publish_envelope(zombie, routing_key=ROUTING_BOOK_UPSERTED)
        # Attempt POST /api/v1/listings on trade-api -> MUST fail 404 book_not_found!
        import httpx
        async with httpx.AsyncClient(base_url="http://trade-api:8000", timeout=5.0) as hc:
            lr = await hc.post(
                "/api/v1/listings/",
                headers={{"Authorization": "Bearer {seller['token']}"}},
                json={{"book_uid": "{book_uid}", "price_cents": 2500, "stock": 2}},
            )
        print(json.dumps({{"zombie_msg": str(zombie.message_id), "listing_status": lr.status_code, "listing_err": lr.json().get("error_code")}}))
    finally:
        await pub.close()
        await t_client.aclose()

asyncio.run(main())
"""
            bres = _exec_in_trade_worker(barrier_script)
            assert bres["listing_status"] == 404 and bres["listing_err"] == "book_not_found"
            deadline = time.monotonic() + 10.0
            while time.monotonic() < deadline:
                seen_z = _pg_exec(
                    "bt3_trade",
                    "trade_db",
                    "BT3_TRADE_DB_PASSWORD",
                    f"SELECT count(*) FROM inbox_messages WHERE message_id = '{bres['zombie_msg']}';",
                ).stdout.strip()
                if seen_z == "1":
                    break
                time.sleep(0.2)
            assert seen_z == "1"
            post_zombie = _pg_exec(
                "bt3_trade",
                "trade_db",
                "BT3_TRADE_DB_PASSWORD",
                f"SELECT deletion_barrier || '|' || title FROM book_catalog_projection WHERE book_uid = '{book_uid}';",
            ).stdout.strip()
            assert post_zombie.startswith("true|") and "ZOMBIE" not in post_zombie
        finally:
            _cleanup(user_uids=users, book_uids=books)


def test_trade_service_listings_orders_concurrency_payment_expiry_and_flash_sale():
    """Verify Trade Service APIs directly against trade_db: search/sort/paging, idempotency, concurrency anti-oversell,
    immutable order book_title snapshot, HMAC payment, expiry worker, delete barrier with ACTIVE/INACTIVE listings,
    and isolated flash-sale Lua+Stream+conservation.
    """
    users: list[str] = []
    books: list[str] = []
    with httpx.Client(base_url=GATEWAY_URL, timeout=5.0) as client:
        try:
            seller = _signup_and_login(client, prefix="ts")
            buyer1 = _signup_and_login(client, prefix="tb")
            buyer2 = _signup_and_login(client, prefix="tc")
            users.extend([seller["uid"], buyer1["uid"], buyer2["uid"]])

            tag = uuid4().hex[:6]
            title_orig = f"Trade Craft {tag}"
            title_new = f"Trade Craft Revised {tag}"
            b1 = client.post(
                "/api/v1/books/",
                headers=seller["headers"],
                json={
                    "title": title_orig,
                    "author": "Craft Author",
                    "publisher": "Craft Press",
                    "published_date": "2024-03-10",
                    "page_count": 410,
                    "language": "en",
                },
            )
            assert b1.status_code == 201, b1.text
            book_uid = b1.json()["uid"]
            books.append(book_uid)

            # Exercise trade-api directly inside Compose network for full Trade domain verification!
            trade_test_script = f"""
import asyncio, json, os, time
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4
import httpx
from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from bt_common.http_client import InternalHTTPClient
from services.trade.config import get_settings
from services.trade.models import BookCatalogProjection, TradeListing, TradeOrder
from services.trade.orders_service import payment_signature
from services.trade.schemas import SimulatedPaymentModel

async def main():
    s = get_settings()
    engine = create_async_engine(s.DATABASE_URL, pool_size=4, max_overflow=0)
    sessions = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
    seller_hdr = {{"Authorization": "Bearer {seller['token']}"}}
    b1_hdr = {{"Authorization": "Bearer {buyer1['token']}"}}
    b2_hdr = {{"Authorization": "Bearer {buyer2['token']}"}}

    async with httpx.AsyncClient(base_url="http://trade-api:8000", timeout=5.0) as hc:
        # 0. Capabilities default fail-closed (test_purchases=False)
        cap = await hc.get("/api/v1/flash-sales/capabilities")
        assert cap.status_code == 200 and cap.json()["test_purchases"] is False

        # 1. Create listing (pulls projection if not yet arrived) -> duplicate active 409
        lr = await hc.post(
            "/api/v1/listings/",
            headers=seller_hdr,
            json={{"book_uid": "{book_uid}", "price_cents": 4500, "stock": 3, "condition": "九成新"}},
        )
        assert lr.status_code == 201 and lr.headers.get("x-service-name") == "trade", lr.text
        listing_uid = lr.json()["uid"]

        dup = await hc.post(
            "/api/v1/listings/",
            headers=seller_hdr,
            json={{"book_uid": "{book_uid}", "price_cents": 4500, "stock": 1}},
        )
        assert dup.status_code == 409 and dup.json()["error_code"] == "listing_already_active"

        # 2. Single-query public search/filter/sort/paging
        browse = await hc.get("/api/v1/listings/", params={{"q": "{tag}", "in_stock": True, "max_price_cents": 5000, "sort": "price_asc"}})
        assert browse.status_code == 200
        items = browse.json()["items"]
        assert len(items) == 1 and items[0]["uid"] == listing_uid
        assert items[0]["book"]["title"] == "{title_orig}"
        assert items[0]["seller_username"] == "{seller['username']}"
        assert items[0]["condition"] == "九成新"

        # 3. Deletion barrier must REJECT with 409 when ACTIVE listing exists
        barrier_client = InternalHTTPClient(caller_service="catalog", target_service="trade", base_url="http://trade-api:8000", internal_secret=lambda: s.INTERNAL_SERVICE_SECRET)
        b_chk = await barrier_client.post(
            "/internal/v1/catalog-barriers/books/{book_uid}/delete-check",
            json_body={{"catalog_version": 2}},
        )
        assert b_chk.status_code == 409 and b_chk.json()["error_code"] == "book_has_listings"
        await barrier_client.aclose()

        # 4. Self-purchase forbidden (403)
        sp = await hc.post(
            "/api/v1/orders/",
            headers={{**seller_hdr, "Idempotency-Key": f"self-{{uuid4().hex[:8]}}"}},
            json={{"listing_uid": listing_uid, "quantity": 1}},
        )
        assert sp.status_code == 403 and sp.json()["error_code"] == "self_purchase"

        # 5. Idempotency: create (201) -> replay same key (200) -> conflict different qty (409)
        idem = f"ord-{{uuid4().hex[:8]}}"
        o1 = await hc.post("/api/v1/orders/", headers={{**b1_hdr, "Idempotency-Key": idem}}, json={{"listing_uid": listing_uid, "quantity": 1}})
        assert o1.status_code == 201 and o1.json()["item"]["book_title"] == "{title_orig}", o1.text
        order1_uid = o1.json()["uid"]
        o1_rep = await hc.post("/api/v1/orders/", headers={{**b1_hdr, "Idempotency-Key": idem}}, json={{"listing_uid": listing_uid, "quantity": 1}})
        assert o1_rep.status_code == 200 and o1_rep.json()["uid"] == order1_uid
        o1_conf = await hc.post("/api/v1/orders/", headers={{**b1_hdr, "Idempotency-Key": idem}}, json={{"listing_uid": listing_uid, "quantity": 2}})
        assert o1_conf.status_code == 409 and o1_conf.json()["error_code"] == "idempotency_conflict"

        # 6. Simulated payment: bad sig -> 401; valid HMAC -> 200 PAID + idempotent replay -> 200; cancel paid -> 409
        pay_body = {{"order_uid": order1_uid, "txn_id": f"txn-{{uuid4().hex[:8]}}", "amount_cents": 4500}}
        bad_pay = await hc.post("/api/v1/orders/payments/simulated", headers={{"X-Simulated-Payment-Signature": "deadbeef"}}, json=pay_body)
        assert bad_pay.status_code == 401
        sig = payment_signature(SimulatedPaymentModel(**pay_body), s.SIMULATED_PAYMENT_SECRET)
        ok_pay = await hc.post("/api/v1/orders/payments/simulated", headers={{"X-Simulated-Payment-Signature": sig}}, json=pay_body)
        assert ok_pay.status_code == 200 and ok_pay.json()["status"] == "PAID"
        rep_pay = await hc.post("/api/v1/orders/payments/simulated", headers={{"X-Simulated-Payment-Signature": sig}}, json=pay_body)
        assert rep_pay.status_code == 200 and rep_pay.json()["txn_id"] == pay_body["txn_id"]
        assert (await hc.post(f"/api/v1/orders/{{order1_uid}}/cancel", headers=b1_hdr)).status_code == 409

        # 7. Concurrent anti-oversell: remaining stock=2, fire 6 concurrent buyers -> exactly 2 succeed, 4 get 409!
        async def try_buy(idx: int):
            return await hc.post(
                "/api/v1/orders/",
                headers={{**b2_hdr, "Idempotency-Key": f"race-{{idx}}-{{uuid4().hex[:6]}}"}},
                json={{"listing_uid": listing_uid, "quantity": 1}},
            )
        results = await asyncio.gather(*[try_buy(i) for i in range(6)])
        created_orders = [r.json()["uid"] for r in results if r.status_code == 201]
        rejected = [r for r in results if r.status_code == 409 and r.json()["error_code"] == "insufficient_stock"]
        assert len(created_orders) == 2 and len(rejected) == 4, [(r.status_code, r.text) for r in results]

        # 8. Cancel 1 order (stock 0 -> 1) and test automatic expiry on the 2nd order via trade-worker!
        c_res = await hc.post(f"/api/v1/orders/{{created_orders[0]}}/cancel", headers=b2_hdr)
        assert c_res.status_code == 200 and c_res.json()["status"] == "CANCELLED"

        # Expire created_orders[1] in PG and verify cancel_next_expired / trade-worker restores stock 1 -> 2!
        async with sessions.begin() as session:
            await session.execute(
                update(TradeOrder)
                .where(TradeOrder.uid == UUID(created_orders[1]))
                .values(created_at=func.clock_timestamp() - timedelta(minutes=20), expires_at=func.clock_timestamp() - timedelta(seconds=5))
            )
        from services.trade.orders_service import OrderService
        async with sessions() as session:
            delay = await OrderService().cancel_next_expired(session)
        assert delay is not None
        o2_after = await hc.get(f"/api/v1/orders/{{created_orders[1]}}", headers=b2_hdr)
        assert o2_after.status_code == 200 and o2_after.json()["status"] == "CANCELLED"

        lst_after = await hc.get(f"/api/v1/listings/{{listing_uid}}")
        assert lst_after.status_code == 200 and lst_after.json()["stock"] == 2

        # 9. Flash sale Lua + Stream + reconciliation in trade_db (explicitly exercising Lua/Stream engine!)
        from services.trade.flash.admission import activate, submit
        from services.trade.flash.consumer import StreamConsumer
        from services.trade.flash.maintenance import audit, maintain
        from services.trade.flash.runtime import SaleKeys, redis_client
        from services.trade.flash.service import FlashSaleService
        from services.trade.schemas import FlashActivityCreate, FlashPurchase
        from bt_common.auth_verify import AuthenticatedActor

        seller_actor = AuthenticatedActor(
            uid=UUID("{seller['uid']}"), role="user", is_verified=True, cred_ver=1,
            sid=uuid4(), jti=uuid4(), token_use="access", iat=0, exp=0, session_exp=0,
        )
        buyer_actor = AuthenticatedActor(
            uid=UUID("{buyer2['uid']}"), role="user", is_verified=True, cred_ver=1,
            sid=uuid4(), jti=uuid4(), token_use="access", iat=0, exp=0, session_exp=0,
        )
        now_utc = datetime.now(UTC)
        async with sessions() as session:
            act = await FlashSaleService().create(
                FlashActivityCreate(
                    listing_uid=UUID(listing_uid),
                    admission_mode="REDIS",
                    price_cents=1999,
                    quota=2,
                    starts_at=now_utc - timedelta(minutes=1),
                    ends_at=now_utc + timedelta(minutes=10),
                ),
                session,
                actor=seller_actor,
            )
        # Public single-query GET /api/v1/flash-sales/ returns activity with book projection + server_time!
        f_pub = await hc.get(f"/api/v1/flash-sales/{{act.uid}}")
        assert f_pub.status_code == 200 and f_pub.json()["listing"]["book"]["title"] == "{title_orig}" and f_pub.json()["server_time"]

        async with redis_client() as r_cli:
            async with sessions() as session:
                act = await activate(session, r_cli, act.uid, seller_actor)
            async with sessions() as session:
                admitted = await submit(session, r_cli, act.uid, buyer_actor, f"fk-{{uuid4().hex[:6]}}", FlashPurchase(), act.generation)
                assert admitted.status == "QUEUED", admitted
            consumer = StreamConsumer(r_cli, sessions, SaleKeys(act.uid, act.generation), "m2t2-test")
            assert await consumer.poll() == 1
            async with sessions() as session:
                diffs = await audit(session, act.uid, seller_actor)
                assert all(v == 0 for v in diffs.values()), diffs
            # Close activity -> returns unsold 1 unit back to listing.stock!
            async with sessions() as session:
                closed = await maintain(session, r_cli, act.uid, seller_actor, close=True)
                assert closed.status == "CLOSED" and closed.available == 0 and closed.returned == 1
            # Clean up Redis test keys for this activity
            keys = SaleKeys(act.uid, act.generation)
            await r_cli.delete(keys.ledger, keys.stream)

        print(json.dumps({{"ok": True, "order1_uid": order1_uid, "listing_uid": listing_uid}}))
    await engine.dispose()

asyncio.run(main())
"""
            res = _exec_in_trade_worker(trade_test_script)
            assert res["ok"] is True

            # 10. Update book title in Catalog -> verify projection updates for browse, while paid order's book_title snapshot stays IMMUTABLE!
            up = client.patch(f"/api/v1/books/{book_uid}", headers=seller["headers"], json={"title": title_new})
            assert up.status_code == 200
            deadline = time.monotonic() + 15.0
            while time.monotonic() < deadline:
                t_now = _pg_exec(
                    "bt3_trade",
                    "trade_db",
                    "BT3_TRADE_DB_PASSWORD",
                    f"SELECT title FROM book_catalog_projection WHERE book_uid = '{book_uid}';",
                ).stdout.strip()
                if t_now == title_new:
                    break
                time.sleep(0.3)
            assert t_now == title_new
            snap_title = _pg_exec(
                "bt3_trade",
                "trade_db",
                "BT3_TRADE_DB_PASSWORD",
                f"SELECT book_title FROM order_items WHERE order_uid = '{res['order1_uid']}';",
            ).stdout.strip()
            assert snap_title == title_orig, f"Historical order book_title snapshot mutated! Got {snap_title}"
        finally:
            _cleanup(user_uids=users, book_uids=books)
