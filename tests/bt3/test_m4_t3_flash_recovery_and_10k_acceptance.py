"""BT3-M4-T3 verification:
1. 100-quota / 10,000-eligible-buyer cross-service flash-sale concurrency acceptance
   (reusing original monolith scenario across real Inventory + Order + PG + Redis + RabbitMQ,
   with auth-api STOPPED during admission to prove 0 Auth HTTP RPC, simultaneous ordinary orders,
   100 same-key replays, 100 alt-key buyer_limit checks, 100 duplicate Stream messages,
   exact entry vs real-order vs failed vs pending accounting, activity close, post-close pay/cancel,
   and 0 conservation/reconciliation differences).
2. Multi-component fault recovery matrix: Redis ledger/stream loss -> auto-pause -> generation
   1->2->3 rebuild -> stale generation & stale outbox rejection -> order-worker & RabbitMQ outage
   with in-flight PROCESSING -> re-entrant CLOSING -> self-heal & CLOSED settlement.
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


def _wait_healthy(container: str, timeout: float = 45.0) -> None:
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
    password = "M4T3FlashPass123!"
    r = client.post(
        "/api/v1/auth/signup",
        json={"email": email, "username": username, "first_name": "Fl", "last_name": "Three", "password": password},
    )
    assert r.status_code == 201, r.text
    uid = r.json()["user"]["uid"]
    assert client.get(f"/api/v1/auth/verify/{_auth_token_helper(uid)}").status_code == 200
    if role != "user":
        _pg_exec("bt3_auth", "auth_db", "BT3_AUTH_DB_PASSWORD", f"UPDATE users SET role='{role}' WHERE uid='{uid}';")
    lr = client.post("/api/v1/auth/login", json={"email": email, "password": password})
    assert lr.status_code == 200, lr.text
    tok = lr.json()["access_token"]
    return {"uid": uid, "token": tok, "headers": {"Authorization": f"Bearer {tok}"}}


def _create_book_and_listing(client: httpx.Client, seller: dict, *, stock: int, price_cents: int = 2800) -> tuple[str, str]:
    tag = uuid4().hex[:6]
    b = client.post(
        "/api/v1/books/",
        headers=seller["headers"],
        json={
            "title": f"M4T3 Flash Book {tag}",
            "author": "Flash Author",
            "publisher": "Flash Press",
            "published_date": "2024-06-01",
            "page_count": 220,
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


def _wait_flash_result(client: httpx.Client, request_id: str, headers: dict, *, target: set[str], timeout: float = 20.0) -> dict:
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


def test_ten_thousand_authenticated_flash_requests_fill_exactly_one_hundred_slots_cross_service():
    """100-quota / 10,000-eligible-buyer cross-service flash acceptance:
    - 10,000 distinct Ed25519-signed eligible buyers fire live HTTP requests against inventory-api
      with auth-api STOPPED (proving 0 Auth HTTP RPC on admission).
    - Simultaneously: 15 ordinary orders compete for 12 ordinary stock + 100 same-key replays +
      100 alternate-key buyer_limit attempts.
    - Verify 202 != order before workers drain, inject 100 duplicate Stream entries, then let live
      inventory-worker + RabbitMQ + order-worker converge all 100 orders across inventory_db & order_db.
    - Verify exact entry/order/failed/pending counts, 0 oversell, 0 duplicate orders, 0 conservation diffs,
      clean activity close, and post-close payment + cancel returning to ordinary stock.
    """
    users: list[str] = []
    books: list[str] = []
    activities: list[str] = []
    redis_keys: list[str] = []

    _compose("up", "-d", "--no-deps", "inventory-api", "order-api", extra_env="BT3_FLASH_SALE_TEST_MODE=true")
    _wait_healthy("booktrade-bt3-inventory-api-1")
    _wait_healthy("booktrade-bt3-order-api-1")

    try:
        with httpx.Client(base_url=GATEWAY_URL, timeout=15.0) as client:
            seller = _signup_verified(client, "m43s")
            ordinary = _signup_verified(client, "m43o")
            users.extend([seller["uid"], ordinary["uid"]])

            book_uid, listing_uid = _create_book_and_listing(client, seller, stock=112, price_cents=2900)
            books.append(book_uid)

            now = datetime.now(UTC)
            r_act = client.post(
                "/api/v1/flash-sales/",
                headers=seller["headers"],
                json={
                    "listing_uid": listing_uid,
                    "admission_mode": "REDIS",
                    "price_cents": 1200,
                    "quota": 100,
                    "starts_at": (now - timedelta(minutes=1)).isoformat(),
                    "ends_at": (now + timedelta(minutes=30)).isoformat(),
                },
            )
            assert r_act.status_code == 201, r_act.text
            act_uid = r_act.json()["uid"]
            activities.append(act_uid)
            ledger_key = f"booktrade:bt3:flash:{{{act_uid}}}:1:ledger"
            stream_key = f"booktrade:bt3:flash:{{{act_uid}}}:1:stream"
            redis_keys.extend([ledger_key, stream_key])

            assert client.post(f"/api/v1/flash-sales/{act_uid}/activate", headers=seller["headers"]).status_code == 200

            # Generate 10,000 real Ed25519 access tokens directly inside auth-api (using private key mounted ONLY there)
            # and save them to a temp file inside WSL, then copy into inventory-api container to run the live HTTP burst
            # against http://inventory-api:8000 & http://order-api:8000 on bt3_internal while auth-api is STOPPED!
            gen_tokens_py = """
import json, time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4
import jwt
from services.auth.config import get_settings

s = get_settings()
priv = Path(s.JWT_PRIVATE_KEY_PATH).read_text(encoding="utf-8")
now = datetime.now(UTC)
iat = int(now.timestamp())
exp = int((now + timedelta(minutes=20)).timestamp())
tokens = []
uids = []
for _ in range(10_000):
    uid = str(uuid4())
    sid = str(uuid4())
    jti = str(uuid4())
    payload = {
        "sub": uid,
        "sid": sid,
        "jti": jti,
        "token_use": "access",
        "role": "user",
        "is_verified": True,
        "cred_ver": 1,
        "iat": iat,
        "exp": exp,
        "session_exp": exp,
    }
    tok = jwt.encode(payload, priv, algorithm="EdDSA", headers={"kid": s.JWT_KEY_ID})
    tokens.append(tok)
    uids.append(uid)
Path("/tmp/bt3_m4_10k_tokens.json").write_text(json.dumps({"tokens": tokens, "uids": uids}), encoding="utf-8")
print(json.dumps({"ok": True, "count": len(tokens)}))
"""
            assert _exec_in("booktrade-bt3-auth-api-1", gen_tokens_py)["count"] == 10_000
            _run([
                *WSL,
                "sh",
                "-c",
                "docker cp booktrade-bt3-auth-api-1:/tmp/bt3_m4_10k_tokens.json /tmp/bt3_m4_10k_tokens.json "
                "&& docker cp /tmp/bt3_m4_10k_tokens.json booktrade-bt3-order-api-1:/tmp/bt3_m4_10k_tokens.json "
                "&& rm -f /tmp/bt3_m4_10k_tokens.json",
            ])

            # Pause inventory-worker briefly during the 10k HTTP burst to prove 202 != order,
            # AND STOP auth-api completely to prove 0 Auth HTTP RPC on all 10,000 flash requests!
            _run([*WSL, "docker", "stop", "booktrade-bt3-inventory-worker-1"])
            _run([*WSL, "docker", "stop", "booktrade-bt3-auth-api-1"])
            try:
                burst_py = f"""
import asyncio, json, time
from collections import Counter
from pathlib import Path
import httpx

async def main():
    data = json.loads(Path("/tmp/bt3_m4_10k_tokens.json").read_text(encoding="utf-8"))
    tokens = data["tokens"]
    uids = data["uids"]
    act_uid = "{act_uid}"
    listing_uid = "{listing_uid}"
    ordinary_tok = "{ordinary['token']}"

    limits = httpx.Limits(max_connections=80, max_keepalive_connections=64)
    async with httpx.AsyncClient(base_url="http://inventory-api:8000", limits=limits, timeout=20.0) as inv_c, \
               httpx.AsyncClient(base_url="http://order-api:8000", limits=limits, timeout=20.0) as ord_c:
        t0 = time.monotonic()

        # 1) Anchor buyer submits 1st request -> 202 QUEUED
        anchor_h = {{"Authorization": f"Bearer {{tokens[0]}}"}}
        anchor = await inv_c.post(
            f"/api/v1/flash-sales/{{act_uid}}/purchase",
            headers={{**anchor_h, "Idempotency-Key": "anchor", "X-Flash-Generation": "1"}},
            json={{}},
        )
        assert anchor.status_code == 202, anchor.text
        anchor_req_id = anchor.json()["request_id"]

        # 2) Run 9,999 distinct eligible buyers + 15 ordinary orders + 100 anchor replays + 100 alt-key attempts!
        remaining = iter(enumerate(tokens[1:], start=1))
        burst_outcomes = []
        winner_tokens = [(tokens[0], uids[0], anchor_req_id)]

        async def post_idempotent(client, url, *, headers, json_body):
            for attempt in range(2):
                try:
                    return await client.post(url, headers=headers, json=json_body)
                except (httpx.ReadError, httpx.RemoteProtocolError):
                    if attempt == 1:
                        raise
                    await asyncio.sleep(0.02)

        async def burst_worker():
            for idx, tok in remaining:
                r = await post_idempotent(
                    inv_c,
                    f"/api/v1/flash-sales/{{act_uid}}/purchase",
                    headers={{"Authorization": f"Bearer {{tok}}", "Idempotency-Key": f"burst-{{idx}}", "X-Flash-Generation": "1"}},
                    json_body={{}},
                )
                body = r.json()
                burst_outcomes.append((r.status_code, body.get("status"), body.get("failure_code")))
                if r.status_code == 202:
                    winner_tokens.append((tok, uids[idx], body["request_id"]))

        async def place_ordinary():
            return await asyncio.gather(*[
                post_idempotent(
                    ord_c,
                    "/api/v1/orders/",
                    headers={{"Authorization": f"Bearer {{ordinary_tok}}", "Idempotency-Key": f"ord10k-{{i}}"}},
                    json_body={{"listing_uid": listing_uid, "quantity": 1}},
                )
                for i in range(15)
            ])

        async def repeat_anchor():
            for batch in range(5):
                replays = await asyncio.gather(*[
                    post_idempotent(
                        inv_c,
                        f"/api/v1/flash-sales/{{act_uid}}/purchase",
                        headers={{**anchor_h, "Idempotency-Key": "anchor", "X-Flash-Generation": "1"}},
                        json_body={{}},
                    )
                    for _ in range(20)
                ])
                assert all(r.status_code == 202 and r.json()["request_id"] == anchor_req_id for r in replays), batch
                alts = await asyncio.gather(*[
                    post_idempotent(
                        inv_c,
                        f"/api/v1/flash-sales/{{act_uid}}/purchase",
                        headers={{**anchor_h, "Idempotency-Key": f"alt-{{batch}}-{{j}}", "X-Flash-Generation": "1"}},
                        json_body={{}},
                    )
                    for j in range(20)
                ])
                assert all(r.status_code == 409 and r.json().get("failure_code") == "buyer_limit" for r in alts), batch

        _, ord_resps, _ = await asyncio.gather(
            asyncio.gather(*(burst_worker() for _ in range(32))),
            place_ordinary(),
            repeat_anchor(),
        )
        elapsed = round(time.monotonic() - t0, 2)

        counts = Counter(burst_outcomes)
        ord_counts = Counter(r.status_code for r in ord_resps)
        assert counts == {{(202, "QUEUED", None): 99, (409, "FAILED", "sold_out"): 9900}}, dict(counts)
        assert ord_counts == {{201: 12, 409: 3}}, dict(ord_counts)
        assert len(winner_tokens) == 100

        # Persist sample 4 winners for post-close payment & cancellation verification!
        sample = [
            {{"token": tok, "uid": uid, "request_id": rid, "order_uid": rid.split(".")[1]}}
            for tok, uid, rid in winner_tokens[:4]
        ]
        print(json.dumps({{
            "ok": True,
            "elapsed_s": elapsed,
            "entry_accepted": 100,
            "entry_sold_out": 9900,
            "ordinary_created": 12,
            "ordinary_rejected": 3,
            "anchor_replays": 100,
            "anchor_limit_rejects": 100,
            "sample_winners": sample,
        }}))

asyncio.run(main())
"""
                burst_res = _exec_in("booktrade-bt3-order-api-1", burst_py)
                assert burst_res["ok"] is True
                sample_winners = burst_res["sample_winners"]

                # Prove 202 != order before StreamConsumer & Order worker drain!
                xlen_before = int(_run([*WSL, "docker", "exec", "booktrade-bt3-redis-critical-1", "redis-cli", "XLEN", stream_key]).stdout.strip())
                r_stock_before = int(_run([*WSL, "docker", "exec", "booktrade-bt3-redis-critical-1", "redis-cli", "HGET", ledger_key, "stock"]).stdout.strip())
                ord_cnt_before = int(_pg_exec("bt3_order", "order_db", "BT3_ORDER_DB_PASSWORD", f"SELECT count(*) FROM orders WHERE flash_activity_uid='{act_uid}';").stdout.strip())
                assert xlen_before == 100 and r_stock_before == 0 and ord_cnt_before == 0, (xlen_before, r_stock_before, ord_cnt_before)

                # Inject 100 duplicate Stream entries of the first message (XLEN 100 -> 200)!
                dup_py = f"""
import asyncio, json
from uuid import UUID
from services.inventory.flash.runtime import SaleKeys, redis_client

async def main():
    keys = SaleKeys(UUID("{act_uid}"), 1)
    async with redis_client() as r:
        (_, msg) = (await r.xrange(keys.stream, count=1))[0]
        pipe = r.pipeline()
        for _ in range(100):
            pipe.xadd(keys.stream, msg)
        await pipe.execute()
        print(json.dumps({{"xlen": await r.xlen(keys.stream)}}))

asyncio.run(main())
"""
                assert _exec_in("booktrade-bt3-inventory-api-1", dup_py)["xlen"] == 200
            finally:
                _run([*WSL, "docker", "start", "booktrade-bt3-auth-api-1"])
                _run([*WSL, "docker", "start", "booktrade-bt3-inventory-worker-1"])
                _wait_healthy("booktrade-bt3-auth-api-1")
                _wait_healthy("booktrade-bt3-inventory-worker-1")

            # Wait for live inventory-worker + RabbitMQ + order-worker to drain ALL 200 Stream messages & settle 100 orders!
            t_drain = time.monotonic()
            deadline = t_drain + 60.0
            succeeded_reqs = 0
            processing_reqs = -1
            ord_summary = ""
            while time.monotonic() < deadline:
                fr_counts = _pg_exec(
                    "bt3_inventory",
                    "inventory_db",
                    "BT3_INVENTORY_DB_PASSWORD",
                    f"SELECT count(*) FILTER (WHERE status='SUCCEEDED') || ':' || "
                    f"count(*) FILTER (WHERE status='PROCESSING') || ':' || "
                    f"count(*) FILTER (WHERE status='FAILED') "
                    f"FROM flash_requests WHERE activity_uid='{act_uid}';",
                ).stdout.strip()
                s_c, p_c, f_c = (int(x) for x in fr_counts.split(":"))
                succeeded_reqs, processing_reqs = s_c, p_c
                ord_summary = _pg_exec(
                    "bt3_order",
                    "order_db",
                    "BT3_ORDER_DB_PASSWORD",
                    f"SELECT count(*) || ':' || count(DISTINCT o.buyer_uid) || ':' || coalesce(sum(i.quantity), 0) "
                    f"FROM orders o JOIN order_items i ON i.order_uid=o.uid WHERE o.flash_activity_uid='{act_uid}';",
                ).stdout.strip()
                if s_c == 100 and p_c == 0 and f_c == 0 and ord_summary == "100:100:100":
                    break
                time.sleep(0.35)
            drain_s = round(time.monotonic() - t_drain, 2)
            assert succeeded_reqs == 100 and processing_reqs == 0 and ord_summary == "100:100:100", (
                succeeded_reqs, processing_reqs, ord_summary
            )

            # Verify XPENDING == 0 & inventory_db / listing conservation!
            xpend_py = f"""
import asyncio, json
from uuid import UUID
from services.inventory.flash.runtime import GROUP, SaleKeys, redis_client
async def main():
    keys = SaleKeys(UUID("{act_uid}"), 1)
    async with redis_client() as r:
        p = await r.xpending(keys.stream, GROUP)
        print(json.dumps({{"pending": p["pending"], "stock": await r.hget(keys.ledger, "stock")}}))
asyncio.run(main())
"""
            xp = _exec_in("booktrade-bt3-inventory-api-1", xpend_py)
            assert xp == {"pending": 0, "stock": "0"}, xp

            lst_state = _pg_exec(
                "bt3_inventory",
                "inventory_db",
                "BT3_INVENTORY_DB_PASSWORD",
                f"SELECT stock || ':' || reserved_stock || ':' || flash_stock FROM listings WHERE uid='{listing_uid}';",
            ).stdout.strip()
            assert lst_state == "0:12:100", lst_state

            # Cross-service /reconciliation before close: ALL 6 diffs == 0!
            rec1 = client.get(f"/api/v1/flash-sales/{act_uid}/reconciliation", headers=seller["headers"])
            assert rec1.status_code == 200 and all(v == 0 for v in rec1.json().values()), rec1.text

            # Close activity -> CLOSED (available=0, reserved=100, sold=0, returned=0)
            cl = client.post(f"/api/v1/flash-sales/{act_uid}/close", headers=seller["headers"])
            assert cl.status_code == 200 and cl.json()["status"] == "CLOSED", cl.text
            assert (cl.json()["available"], cl.json()["reserved"], cl.json()["sold"], cl.json()["returned"]) == (0, 100, 0, 0)

            # Post-close settlement spot check: 2 flash orders PAID -> COMMITTED (sold=2, flash_stock=98),
            # 2 flash orders CANCELLED -> RELEASED directly back to ordinary listings.stock (+2, returned=2, flash_stock=96)!
            for w in sample_winners[:2]:
                rp = client.post(
                    f"/api/v1/flash-sales/orders/{w['order_uid']}/simulate-payment",
                    headers={"Authorization": f"Bearer {w['token']}"},
                )
                assert rp.status_code == 200 and rp.json()["status"] == "PAID", rp.text
            for w in sample_winners[2:4]:
                rc = client.post(
                    f"/api/v1/orders/{w['order_uid']}/cancel",
                    headers={"Authorization": f"Bearer {w['token']}"},
                )
                assert rc.status_code == 200 and rc.json()["status"] == "CANCELLED", rc.text

            deadline = time.monotonic() + 20.0
            final_lst = ""
            final_act = ""
            while time.monotonic() < deadline:
                final_lst = _pg_exec(
                    "bt3_inventory",
                    "inventory_db",
                    "BT3_INVENTORY_DB_PASSWORD",
                    f"SELECT stock || ':' || reserved_stock || ':' || flash_stock FROM listings WHERE uid='{listing_uid}';",
                ).stdout.strip()
                final_act = _pg_exec(
                    "bt3_inventory",
                    "inventory_db",
                    "BT3_INVENTORY_DB_PASSWORD",
                    f"SELECT available || ':' || reserved || ':' || sold || ':' || returned FROM flash_activities WHERE uid='{act_uid}';",
                ).stdout.strip()
                if final_lst == "2:12:96" and final_act == "0:96:2:2":
                    break
                time.sleep(0.25)
            assert final_lst == "2:12:96" and final_act == "0:96:2:2", (final_lst, final_act)

            # Final cross-service reconciliation (6/6 diffs == 0) + order reconcile_cli (ok: true)!
            rec2 = client.get(f"/api/v1/flash-sales/{act_uid}/reconciliation", headers=seller["headers"])
            assert rec2.status_code == 200 and all(v == 0 for v in rec2.json().values()), rec2.text
            cli_rec = _run([*WSL, "docker", "exec", "booktrade-bt3-order-api-1", "python", "-m", "services.order.reconcile_cli", "reconcile"])
            cli_data = json.loads(cli_rec.stdout.strip().splitlines()[-1])
            assert cli_data["ok"] is True and cli_data["discrepancy_count"] == 0, cli_data

            print(
                f"M4-T3 10k Acceptance: 10,000 eligible buyers (0 Auth RPC, burst={burst_res['elapsed_s']}s, drain={drain_s}s) -> "
                f"entry_accepted=100, entry_sold_out=9900, committed_orders=100 (100 unique buyers, 100 units), "
                f"ordinary=12/15, dup_stream=100, failed_pg=0, pending=0, reconciliation_diffs=0"
            )
    finally:
        _run([*WSL, "docker", "exec", "booktrade-bt3-auth-api-1", "rm", "-f", "/tmp/bt3_m4_10k_tokens.json"], check=False)
        _run([*WSL, "docker", "exec", "booktrade-bt3-order-api-1", "rm", "-f", "/tmp/bt3_m4_10k_tokens.json"], check=False)
        if redis_keys:
            _run([*WSL, "docker", "exec", "booktrade-bt3-redis-critical-1", "redis-cli", "DEL", *redis_keys], check=False)
        _cleanup(users=users, books=books, activities=activities)
        _compose("up", "-d", "--no-deps", "inventory-api", "order-api")
        _wait_healthy("booktrade-bt3-inventory-api-1")
        _wait_healthy("booktrade-bt3-order-api-1")


def test_flash_fault_recovery_redis_loss_generation_rebuild_rabbitmq_outage_and_reentrant_close():
    """Verify full cross-service fault matrix:
    1. Redis ledger loss -> auto-pause (PAUSED) -> non-owner 403 -> owner recover gen 1->2 (idempotent) ->
       gen-1 Redis-only request marked generation_reset -> gen-1 SUCCEEDED buyer still buyer_limit in gen 2.
    2. Full Redis ledger+stream loss in gen 2 -> recover gen 2->3 -> lost request UNKNOWN (zero false order) ->
       late gen-2 Stream payload rejected stale_generation -> stale gen-1 flash.stock.return ignored.
    3. Order-worker stop + RabbitMQ stop/restart during in-flight PROCESSING -> seller POST /close fences
       into CLOSING & returns 503 refusing to drop in-flight order -> workers/broker recover -> order created &
       linked -> re-entrant POST /close settles CLOSED returning remaining available to listings.stock!
    4. Post-close payment & cancel settle cleanly with 6/6 cross-service reconciliation diffs == 0!
    """
    users: list[str] = []
    books: list[str] = []
    activities: list[str] = []
    redis_keys: list[str] = []

    _compose("up", "-d", "--no-deps", "inventory-api", "order-api", extra_env="BT3_FLASH_SALE_TEST_MODE=true")
    _wait_healthy("booktrade-bt3-inventory-api-1")
    _wait_healthy("booktrade-bt3-order-api-1")

    try:
        with httpx.Client(base_url=GATEWAY_URL, timeout=15.0) as client:
            seller = _signup_verified(client, "m4fs")
            b1 = _signup_verified(client, "m4fa")
            b2 = _signup_verified(client, "m4fb")
            b3 = _signup_verified(client, "m4fc")
            b4 = _signup_verified(client, "m4fd")
            users.extend([seller["uid"], b1["uid"], b2["uid"], b3["uid"], b4["uid"]])

            book_uid, listing_uid = _create_book_and_listing(client, seller, stock=5, price_cents=2600)
            books.append(book_uid)

            now = datetime.now(UTC)
            r_act = client.post(
                "/api/v1/flash-sales/",
                headers=seller["headers"],
                json={
                    "listing_uid": listing_uid,
                    "admission_mode": "REDIS",
                    "price_cents": 1100,
                    "quota": 4,
                    "starts_at": (now - timedelta(minutes=1)).isoformat(),
                    "ends_at": (now + timedelta(minutes=25)).isoformat(),
                },
            )
            assert r_act.status_code == 201, r_act.text
            act_uid = r_act.json()["uid"]
            activities.append(act_uid)
            for g in (1, 2, 3):
                redis_keys.extend([
                    f"booktrade:bt3:flash:{{{act_uid}}}:{g}:ledger",
                    f"booktrade:bt3:flash:{{{act_uid}}}:{g}:stream",
                ])

            assert client.post(f"/api/v1/flash-sales/{act_uid}/activate", headers=seller["headers"]).status_code == 200

            # 1) b1 wins & settles to SUCCEEDED in gen 1
            p1 = client.post(
                f"/api/v1/flash-sales/{act_uid}/purchase",
                headers={**b1["headers"], "Idempotency-Key": "f-b1", "X-Flash-Generation": "1"},
                json={},
            )
            assert p1.status_code == 202
            res1 = _wait_flash_result(client, p1.json()["request_id"], b1["headers"], target={"SUCCEEDED"})
            ord1_uid = res1["order_uid"]

            # Pause inventory-worker so b2 stays in Redis Stream only, then delete gen-1 Redis ledger!
            _run([*WSL, "docker", "stop", "booktrade-bt3-inventory-worker-1"])
            try:
                p2 = client.post(
                    f"/api/v1/flash-sales/{act_uid}/purchase",
                    headers={**b2["headers"], "Idempotency-Key": "f-b2-stream", "X-Flash-Generation": "1"},
                    json={},
                )
                assert p2.status_code == 202
                b2_req_id = p2.json()["request_id"]
                _run([*WSL, "docker", "exec", "booktrade-bt3-redis-critical-1", "redis-cli", "DEL", f"booktrade:bt3:flash:{{{act_uid}}}:1:ledger"])

                # b3 hits missing ledger -> 503 UNKNOWN & activity auto-pauses (PAUSED)!
                p3_miss = client.post(
                    f"/api/v1/flash-sales/{act_uid}/purchase",
                    headers={**b3["headers"], "Idempotency-Key": "f-b3-miss", "X-Flash-Generation": "1"},
                    json={},
                )
                assert p3_miss.status_code == 503 and p3_miss.json()["status"] == "UNKNOWN"
                assert client.get(f"/api/v1/flash-sales/{act_uid}").json()["status"] == "PAUSED"

                # Non-owner recover -> 403; Owner recover gen 1 -> gen 2 ACTIVE (idempotent repeat!)
                assert client.post(f"/api/v1/flash-sales/{act_uid}/recover", headers={**b2["headers"], "X-Flash-Generation": "1"}).status_code == 403
                rec_g2 = client.post(f"/api/v1/flash-sales/{act_uid}/recover", headers={**seller["headers"], "X-Flash-Generation": "1"})
                assert rec_g2.status_code == 200 and rec_g2.json()["generation"] == 2 and rec_g2.json()["status"] == "ACTIVE", rec_g2.text
                assert client.post(f"/api/v1/flash-sales/{act_uid}/recover", headers={**seller["headers"], "X-Flash-Generation": "1"}).json() == rec_g2.json()

                # Verify b2's stranded gen-1 Stream request was marked generation_reset; b1 stays SUCCEEDED & buyer_limit in gen 2!
                assert client.get(f"/api/v1/flash-sales/requests/{b2_req_id}", headers=b2["headers"]).json()["failure_code"] == "generation_reset"
                assert client.get(f"/api/v1/flash-sales/requests/{p1.json()['request_id']}", headers=b1["headers"]).json()["status"] == "SUCCEEDED"
                assert client.post(
                    f"/api/v1/flash-sales/{act_uid}/purchase",
                    headers={**b1["headers"], "Idempotency-Key": "f-b1-gen2", "X-Flash-Generation": "2"},
                    json={},
                ).json()["failure_code"] == "buyer_limit"
                g2_stock = _run([*WSL, "docker", "exec", "booktrade-bt3-redis-critical-1", "redis-cli", "HGET", f"booktrade:bt3:flash:{{{act_uid}}}:2:ledger", "stock"]).stdout.strip()
                assert g2_stock == "3", g2_stock

                # 2) Full Redis loss (ledger + stream deleted) in gen 2 -> recover gen 2 -> gen 3!
                p3_lost = client.post(
                    f"/api/v1/flash-sales/{act_uid}/purchase",
                    headers={**b3["headers"], "Idempotency-Key": "f-b3-lost", "X-Flash-Generation": "2"},
                    json={},
                )
                assert p3_lost.status_code == 202
                b3_lost_id = p3_lost.json()["request_id"]
                save_g2_py = f"""
import asyncio, json
from uuid import UUID
from services.inventory.flash.runtime import SaleKeys, redis_client
async def main():
    keys = SaleKeys(UUID("{act_uid}"), 2)
    async with redis_client() as r:
        (_, fields) = (await r.xrange(keys.stream))[-1]
        await r.delete(keys.ledger, keys.stream)
        print(json.dumps({{"raw": fields["purchase"]}}))
asyncio.run(main())
"""
                g2_raw = _exec_in("booktrade-bt3-inventory-api-1", save_g2_py)["raw"]
                rec_g3 = client.post(f"/api/v1/flash-sales/{act_uid}/recover", headers={**seller["headers"], "X-Flash-Generation": "2"})
                assert rec_g3.status_code == 200 and rec_g3.json()["generation"] == 3 and rec_g3.json()["status"] == "ACTIVE"
                assert client.get(f"/api/v1/flash-sales/requests/{b3_lost_id}", headers=b3["headers"]).json()["status"] == "UNKNOWN"
                assert client.post(
                    f"/api/v1/flash-sales/{act_uid}/purchase",
                    headers={**b3["headers"], "Idempotency-Key": "f-b3-lost", "X-Flash-Generation": "2"},
                    json={},
                ).json()["status"] == "UNKNOWN"

                # Late gen-2 Stream payload rejected as stale_generation; stale gen-1 flash.stock.return ignored!
                stale_check_py = f"""
import asyncio, json
from uuid import UUID
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from services.inventory.config import get_settings
from services.inventory.flash.notifications import return_cancelled_stock
from services.inventory.flash.runtime import SaleKeys, decode, redis_client
from services.inventory.flash.service import FlashSaleService

async def main():
    s = get_settings()
    engine = create_async_engine(s.DATABASE_URL, pool_size=2, max_overflow=0)
    sessions = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
    purchase = decode({json.dumps(g2_raw)})
    async with sessions.begin() as session:
        row = await FlashSaleService().reserve_flash_request(session, purchase)
        assert row.status == "FAILED" and row.failure_code == "stale_generation", (row.status, row.failure_code)
    await return_cancelled_stock(sessions, {{"activity_uid": "{act_uid}", "generation": 1, "order_uid": "{ord1_uid}", "quantity": 1}})
    async with redis_client() as r:
        g3_stock = await r.hget(SaleKeys(UUID("{act_uid}"), 3).ledger, "stock")
        assert g3_stock == "3", g3_stock
    await engine.dispose()
    print(json.dumps({{"ok": True}}))

asyncio.run(main())
"""
                assert _exec_in("booktrade-bt3-inventory-api-1", stale_check_py)["ok"] is True
            finally:
                _run([*WSL, "docker", "start", "booktrade-bt3-inventory-worker-1"])
                _wait_healthy("booktrade-bt3-inventory-worker-1")

            # 3) Order-worker stop + RabbitMQ outage while in-flight PROCESSING -> re-entrant CLOSING -> recovery -> CLOSED!
            _run([*WSL, "docker", "stop", "booktrade-bt3-order-worker-1"])
            try:
                p4 = client.post(
                    f"/api/v1/flash-sales/{act_uid}/purchase",
                    headers={**b4["headers"], "Idempotency-Key": "f-b4-inflight", "X-Flash-Generation": "3"},
                    json={},
                )
                assert p4.status_code == 202
                b4_req_id = p4.json()["request_id"]
                _wait_flash_result(client, b4_req_id, b4["headers"], target={"PROCESSING"})

                # Seller tries to close while b4 is STILL PROCESSING (Order has not confirmed yet!) ->
                # Activity moves to CLOSING (fenced!) and returns 503 — NEVER drops in-flight order!
                cl_early = client.post(f"/api/v1/flash-sales/{act_uid}/close", headers=seller["headers"])
                assert cl_early.status_code == 503, cl_early.text
                assert client.get(f"/api/v1/flash-sales/{act_uid}").json()["status"] == "CLOSING"

                # Inject real RabbitMQ broker restart while CLOSING + message queued!
                _run([*WSL, "docker", "stop", "booktrade-bt3-rabbitmq-1"])
                _run([*WSL, "docker", "start", "booktrade-bt3-rabbitmq-1"])
                _wait_healthy("booktrade-bt3-rabbitmq-1")
            finally:
                _run([*WSL, "docker", "start", "booktrade-bt3-order-worker-1"])
                _wait_healthy("booktrade-bt3-order-worker-1")

            # Wait for b4 to converge to SUCCEEDED after RabbitMQ & order-worker recover!
            res4 = _wait_flash_result(client, b4_req_id, b4["headers"], target={"SUCCEEDED"}, timeout=25.0)
            ord4_uid = res4["order_uid"]
            assert ord4_uid is not None

            # Re-entrant POST /close now succeeds (200 CLOSED), returning remaining 2 available -> listings.stock (1 + 2 = 3)!
            cl_done = client.post(f"/api/v1/flash-sales/{act_uid}/close", headers=seller["headers"])
            assert cl_done.status_code == 200 and cl_done.json()["status"] == "CLOSED", cl_done.text
            assert (cl_done.json()["available"], cl_done.json()["reserved"], cl_done.json()["sold"], cl_done.json()["returned"]) == (0, 2, 0, 2)

            # 4) Post-close: b1 pays (COMMITTED), b4 cancels (RELEASED -> listings.stock 3 -> 4, returned 2 -> 3)!
            assert client.post(f"/api/v1/flash-sales/orders/{ord1_uid}/simulate-payment", headers=b1["headers"]).status_code == 200
            assert client.post(f"/api/v1/orders/{ord4_uid}/cancel", headers=b4["headers"]).status_code == 200

            deadline = time.monotonic() + 20.0
            while time.monotonic() < deadline:
                lst_st = _pg_exec("bt3_inventory", "inventory_db", "BT3_INVENTORY_DB_PASSWORD", f"SELECT stock || ':' || flash_stock FROM listings WHERE uid='{listing_uid}';").stdout.strip()
                act_st = _pg_exec("bt3_inventory", "inventory_db", "BT3_INVENTORY_DB_PASSWORD", f"SELECT available || ':' || reserved || ':' || sold || ':' || returned FROM flash_activities WHERE uid='{act_uid}';").stdout.strip()
                if lst_st == "4:0" and act_st == "0:0:1:3":
                    break
                time.sleep(0.25)
            assert lst_st == "4:0" and act_st == "0:0:1:3", (lst_st, act_st)

            rec = client.get(f"/api/v1/flash-sales/{act_uid}/reconciliation", headers=seller["headers"])
            assert rec.status_code == 200 and all(v == 0 for v in rec.json().values()), rec.text
            cli_rec = _run([*WSL, "docker", "exec", "booktrade-bt3-order-api-1", "python", "-m", "services.order.reconcile_cli", "reconcile"])
            assert json.loads(cli_rec.stdout.strip().splitlines()[-1])["ok"] is True
    finally:
        if redis_keys:
            _run([*WSL, "docker", "exec", "booktrade-bt3-redis-critical-1", "redis-cli", "DEL", *redis_keys], check=False)
        _cleanup(users=users, books=books, activities=activities)
        _compose("up", "-d", "--no-deps", "inventory-api", "order-api")
        _wait_healthy("booktrade-bt3-inventory-api-1")
        _wait_healthy("booktrade-bt3-order-api-1")
