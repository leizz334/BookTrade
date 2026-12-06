"""Read-only snapshot migration, offline restore, and 5-dimension reconciliation for BT3 Demo (BT3-M6-T1).

Migrates the retained monolith demo dataset (booktrade_demo: 300 books, 26 tags, 50 users,
600 listings, 500 reviews, 500 favorites, historical/demo orders, payments, and 10 flash activities)
into the independent 4-service BT3 demo databases:
- auth_db (bt3_auth): users
- catalog_db (bt3_catalog): books, tags, book_tags, reviews, book_favorites
- inventory_db (bt3_inventory): seller_projection, book_catalog_projection, listings,
  flash_activities, flash_requests, inventory_reservations
- order_db (bt3_order): orders, order_items, order_payments, saga_operations
- redis-cache (booktrade:bt3:demo:): day/week popular ZSet rankings (NX)

Safety guarantees:
1. Source monolith DB is ALWAYS read inside `SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY`.
2. Zero writes or mutations to `booktrade_demo` or `booktrade-m5-verify_*` volumes.
3. All target imports use `ON CONFLICT DO NOTHING` (zero overwrite, repeat run inserts 0 rows).
4. Zero cross-database SQL JOINs; each service DB uses its own non-superuser role.
5. Never prints or writes credentials/hashes into repository files.
"""

from __future__ import annotations

import argparse
from contextlib import contextmanager
from datetime import UTC, date, datetime, time, timedelta
import hashlib
import json
import os
from pathlib import Path
import sys
from typing import Any
from uuid import UUID, uuid5

RESERVATION_UUID_NAMESPACE = UUID("8b7f5a3e-6b90-4a93-95c8-64b0f62d50f1")


def reservation_id_for_order(order_uid: UUID | str) -> UUID:
    return uuid5(RESERVATION_UUID_NAMESPACE, f"reserve:{order_uid}")


def saga_id_for_order(order_uid: UUID | str) -> UUID:
    return uuid5(RESERVATION_UUID_NAMESPACE, f"saga:{order_uid}")


def _normalize_psycopg2_dsn(dsn: str) -> str:
    return dsn.replace("postgresql+asyncpg://", "postgresql://")


@contextmanager
def _pg_connect(dsn: str, *, read_only: bool = False):
    import psycopg2
    import psycopg2.extras

    psycopg2.extras.register_uuid()
    conn = psycopg2.connect(_normalize_psycopg2_dsn(dsn))
    try:
        if read_only:
            conn.set_session(readonly=True, autocommit=False)
        yield conn
    finally:
        conn.close()


def _fetch_all_dicts(cur, sql: str, params: tuple[Any, ...] | None = None) -> list[dict[str, Any]]:
    cur.execute(sql, params)
    cols = [d[0] for d in cur.description]
    return [dict(zip(cols, row, strict=True)) for row in cur.fetchall()]


def _json_default(val: Any) -> Any:
    if isinstance(val, (datetime, date, time)):
        return val.isoformat()
    if isinstance(val, UUID):
        return str(val)
    raise TypeError(f"Unsupported type: {type(val)!r}")


def _table_fingerprint(rows: list[dict[str, Any]], *, exclude_cols: set[str] | None = None) -> str:
    excl = exclude_cols or set()
    cleaned = [{k: v for k, v in r.items() if k not in excl} for r in rows]
    raw = json.dumps(cleaned, sort_keys=True, ensure_ascii=False, default=_json_default).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def _book_fp(row: dict[str, Any]) -> str:
    canonical = {
        "uid": str(row["uid"]),
        "title": row["title"],
        "author": row["author"],
        "isbn": row["isbn"],
        "publisher": row["publisher"],
        "published_date": str(row["published_date"])[:10],
        "published_date_precision": row["published_date_precision"] or "day",
        "page_count": row["page_count"],
        "language": row["language"],
        "description": row["description"],
        "cover_url": row["cover_url"],
    }
    return hashlib.sha256(json.dumps(canonical, sort_keys=True, ensure_ascii=False).encode("utf-8")).hexdigest()


def _seller_fp(row: dict[str, Any]) -> str:
    canonical = {
        "uid": str(row["uid"]),
        "username": row["username"],
        "is_verified": bool(row["is_verified"]),
    }
    return hashlib.sha256(json.dumps(canonical, sort_keys=True, ensure_ascii=False).encode("utf-8")).hexdigest()


def extract_monolith_snapshot(source_dsn: str) -> dict[str, Any]:
    """Read consistent snapshot from source monolith DB inside REPEATABLE READ, READ ONLY."""
    with _pg_connect(source_dsn, read_only=True) as conn:
        with conn.cursor() as cur:
            cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY;")
            cur.execute("SELECT current_database(), current_user;")
            db_name, db_user = cur.fetchone()

            cur.execute("SELECT count(*) FROM outbox_events WHERE status IN ('PENDING', 'DELIVERED');")
            open_outbox = int(cur.fetchone()[0])
            cur.execute("SELECT count(*) FROM flash_requests WHERE status = 'PROCESSING';")
            inflight_flash = int(cur.fetchone()[0])

            preflight = {
                "ok": open_outbox == 0 and inflight_flash == 0,
                "source_database": db_name,
                "source_role": db_user,
                "open_outbox_events": open_outbox,
                "inflight_flash_requests": inflight_flash,
            }
            if not preflight["ok"]:
                conn.rollback()
                return {"ok": False, "stage": "preflight", "preflight": preflight}

            cur.execute(
                "SELECT table_name FROM information_schema.tables "
                "WHERE table_schema='public' AND table_name IN ('booktag', 'book_tags');"
            )
            bt_table = cur.fetchone()[0]

            tables: dict[str, list[dict[str, Any]]] = {
                "users": _fetch_all_dicts(
                    cur,
                    "SELECT uid, username, email, first_name, last_name, role, is_verified, password_hash, "
                    "created_at, update_at FROM users ORDER BY uid;",
                ),
                "books": _fetch_all_dicts(
                    cur,
                    "SELECT uid, title, author, publisher, published_date, published_date_precision, "
                    "page_count, language, isbn, description, cover_url, user_uid, created_at, update_at "
                    "FROM books ORDER BY uid;",
                ),
                "tags": _fetch_all_dicts(cur, "SELECT uid, name, created_at FROM tags ORDER BY uid;"),
                "book_tags": _fetch_all_dicts(
                    cur, f"SELECT book_id, tag_id FROM {bt_table} ORDER BY book_id, tag_id;"
                ),
                "reviews": _fetch_all_dicts(
                    cur,
                    "SELECT uid, rating, review_text, user_uid, book_uid, created_at, update_at "
                    "FROM reviews ORDER BY uid;",
                ),
                "book_favorites": _fetch_all_dicts(
                    cur,
                    "SELECT user_uid, book_uid, created_at FROM book_favorites ORDER BY user_uid, book_uid;",
                ),
                "listings": _fetch_all_dicts(
                    cur,
                    "SELECT uid, book_uid, seller_uid, price_cents, condition, stock, reserved_stock, "
                    "flash_stock, status, created_at, update_at FROM listings ORDER BY uid;",
                ),
                "flash_activities": _fetch_all_dicts(
                    cur,
                    "SELECT uid, listing_uid, status, generation, admission_mode, price_cents, quota, "
                    "available, reserved, sold, returned, starts_at, ends_at FROM flash_activities ORDER BY uid;",
                ),
                "flash_requests": _fetch_all_dicts(
                    cur,
                    "SELECT uid, activity_uid, buyer_uid, generation, request_hash, status, order_uid, "
                    "failure_code FROM flash_requests ORDER BY uid;",
                ),
                "orders": _fetch_all_dicts(
                    cur,
                    "SELECT uid, buyer_uid, idempotency_key, flash_activity_uid, request_hash, status, "
                    "created_at, update_at, expires_at FROM orders ORDER BY uid;",
                ),
                "order_items": _fetch_all_dicts(
                    cur,
                    "SELECT order_uid, listing_uid, book_uid, seller_uid, book_title, unit_price_cents, "
                    "quantity, total_cents FROM order_items ORDER BY order_uid;",
                ),
                "order_payments": _fetch_all_dicts(
                    cur,
                    "SELECT txn_id, order_uid, amount_cents, paid_at FROM order_payments ORDER BY txn_id;",
                ),
            }
        conn.rollback()

    fingerprints = {
        tbl: _table_fingerprint(rows, exclude_cols={"password_hash"} if tbl == "users" else None)
        for tbl, rows in tables.items()
    }
    return {
        "ok": True,
        "preflight": preflight,
        "counts": {k: len(v) for k, v in tables.items()},
        "fingerprints": fingerprints,
        "tables": tables,
    }


def save_private_snapshot(snapshot: dict[str, Any], path: Path) -> None:
    raw = json.dumps(snapshot, ensure_ascii=False, default=_json_default).encode("utf-8")
    tmp = path.with_suffix(".tmp")
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        os.write(fd, raw)
    finally:
        os.close(fd)
    os.replace(tmp, path)
    os.chmod(path, 0o600)


def load_private_snapshot(path: Path) -> dict[str, Any]:
    return json.loads(path.read_text(encoding="utf-8"))


def seed_demo_rankings(cache_redis_url: str, prefix: str, books: list[dict[str, Any]]) -> dict[str, Any]:
    """Seed synthetic UTC day/week ZSet rankings (NX) into redis-cache."""
    from redis import Redis

    ordered_books = sorted(books, key=lambda b: str(b["isbn"] or ""))
    # Preserve the deterministic catalog order from catalog_verified.json if available, else sorted by uid
    cat_file = Path(__file__).with_name("demo_data") / "catalog_verified.json"
    if cat_file.exists():
        isbn_order = {
            r["isbn"]: idx
            for idx, r in enumerate(json.loads(cat_file.read_text(encoding="utf-8")).get("records", []))
        }
        ordered_books = sorted(books, key=lambda b: isbn_order.get(b["isbn"], 999_999))

    now = datetime.now(UTC)
    midnight = now.replace(hour=0, minute=0, second=0, microsecond=0)
    windows = {
        "day": (midnight, midnight + timedelta(days=1), 350, 7),
        "week": (
            midnight - timedelta(days=midnight.weekday()),
            midnight - timedelta(days=midnight.weekday()) + timedelta(days=7),
            1950,
            31,
        ),
    }

    summary: dict[str, Any] = {}
    client = Redis.from_url(cache_redis_url, decode_responses=True)
    try:
        for win, (start, end, base, step) in windows.items():
            key = f"{prefix}discovery:v1:{{heat}}:{win}:{start.date().isoformat()}"
            scores = {str(b["uid"]): base - idx * step for idx, b in enumerate(ordered_books[:40])}
            exp_ts = int((end + timedelta(days=2)).timestamp())
            pipe = client.pipeline(transaction=True)
            pipe.zadd(key, scores, nx=True)
            pipe.expireat(key, exp_ts, nx=True)
            inserted, _ = pipe.execute()
            members = client.zrange(key, 0, -1, withscores=True)
            summary[win] = {
                "inserted": int(inserted),
                "members": len(members),
                "scores_sha256": hashlib.sha256(json.dumps(members).encode("utf-8")).hexdigest(),
                "ttl_seconds": int(client.ttl(key)),
            }
    finally:
        client.close()
    return summary


def import_and_reconcile_four_services(
    *,
    snapshot: dict[str, Any],
    auth_dsn: str,
    catalog_dsn: str,
    inventory_dsn: str,
    order_dsn: str,
    cache_redis_url: str = "",
    redis_prefix: str = "",
    verify_only: bool = False,
) -> dict[str, Any]:
    tables = snapshot["tables"]
    items_by_order = {str(r["order_uid"]): r for r in tables["order_items"]}
    flash_req_by_order = {
        str(r["order_uid"]): r for r in tables["flash_requests"] if r["order_uid"] is not None
    }

    inserted = {
        "users": 0,
        "books": 0,
        "tags": 0,
        "book_tags": 0,
        "reviews": 0,
        "book_favorites": 0,
        "seller_projection": 0,
        "book_catalog_projection": 0,
        "listings": 0,
        "flash_activities": 0,
        "flash_requests": 0,
        "inventory_reservations": 0,
        "orders": 0,
        "order_items": 0,
        "order_payments": 0,
        "saga_operations": 0,
    }

    if not verify_only:
        with _pg_connect(auth_dsn) as auth_conn:
            with auth_conn.cursor() as cur:
                for u in tables["users"]:
                    cur.execute(
                        """
                        INSERT INTO users (
                            uid, username, email, first_name, last_name, role, is_verified,
                            is_active, password_hash, security_version, profile_version, created_at, update_at
                        ) VALUES (
                            %(uid)s, %(username)s, %(email)s, %(first_name)s, %(last_name)s, %(role)s,
                            %(is_verified)s, true, %(password_hash)s, 1, 1, %(created_at)s, %(update_at)s
                        ) ON CONFLICT (uid) DO NOTHING;
                        """,
                        u,
                    )
                    inserted["users"] += cur.rowcount
            auth_conn.commit()

        with _pg_connect(catalog_dsn) as cat_conn:
            with cat_conn.cursor() as cur:
                for b in tables["books"]:
                    cur.execute(
                        """
                        INSERT INTO books (
                            uid, title, author, publisher, published_date, published_date_precision,
                            page_count, language, isbn, description, cover_url, user_uid,
                            lifecycle_status, catalog_version, deleting_since, created_at, update_at
                        ) VALUES (
                            %(uid)s, %(title)s, %(author)s, %(publisher)s, %(published_date)s,
                            %(published_date_precision)s, %(page_count)s, %(language)s, %(isbn)s,
                            %(description)s, %(cover_url)s, %(user_uid)s,
                            'ACTIVE', 1, NULL, %(created_at)s, %(update_at)s
                        ) ON CONFLICT (uid) DO NOTHING;
                        """,
                        b,
                    )
                    inserted["books"] += cur.rowcount
                for t in tables["tags"]:
                    cur.execute(
                        "INSERT INTO tags (uid, name, created_at) VALUES (%(uid)s, %(name)s, %(created_at)s) "
                        "ON CONFLICT (uid) DO NOTHING;",
                        t,
                    )
                    inserted["tags"] += cur.rowcount
                for bt in tables["book_tags"]:
                    cur.execute(
                        "INSERT INTO book_tags (book_id, tag_id) VALUES (%(book_id)s, %(tag_id)s) "
                        "ON CONFLICT (book_id, tag_id) DO NOTHING;",
                        bt,
                    )
                    inserted["book_tags"] += cur.rowcount
                for r in tables["reviews"]:
                    cur.execute(
                        """
                        INSERT INTO reviews (uid, rating, review_text, user_uid, book_uid, created_at, update_at)
                        VALUES (%(uid)s, %(rating)s, %(review_text)s, %(user_uid)s, %(book_uid)s, %(created_at)s, %(update_at)s)
                        ON CONFLICT (uid) DO NOTHING;
                        """,
                        r,
                    )
                    inserted["reviews"] += cur.rowcount
                for fav in tables["book_favorites"]:
                    cur.execute(
                        """
                        INSERT INTO book_favorites (user_uid, book_uid, created_at)
                        VALUES (%(user_uid)s, %(book_uid)s, %(created_at)s)
                        ON CONFLICT (user_uid, book_uid) DO NOTHING;
                        """,
                        fav,
                    )
                    inserted["book_favorites"] += cur.rowcount
            cat_conn.commit()

        with _pg_connect(auth_dsn, read_only=True) as auth_conn:
            with auth_conn.cursor() as cur:
                auth_users = _fetch_all_dicts(
                    cur, "SELECT uid, username, is_verified, profile_version FROM users ORDER BY uid;"
                )
        with _pg_connect(catalog_dsn, read_only=True) as cat_conn:
            with cat_conn.cursor() as cur:
                cat_books = _fetch_all_dicts(
                    cur,
                    "SELECT uid, title, author, isbn, publisher, published_date, published_date_precision, "
                    "page_count, language, description, cover_url, user_uid, catalog_version, created_at, update_at "
                    "FROM books WHERE lifecycle_status = 'ACTIVE' ORDER BY uid;",
                )

        with _pg_connect(inventory_dsn) as inv_conn:
            with inv_conn.cursor() as cur:
                for u in auth_users:
                    cur.execute(
                        """
                        INSERT INTO seller_projection (user_uid, username, is_verified, source_version, updated_at)
                        VALUES (%(uid)s, %(username)s, %(is_verified)s, %(profile_version)s, clock_timestamp())
                        ON CONFLICT (user_uid) DO NOTHING;
                        """,
                        u,
                    )
                    inserted["seller_projection"] += cur.rowcount
                for b in cat_books:
                    cur.execute(
                        """
                        INSERT INTO book_catalog_projection (
                            book_uid, title, author, isbn, publisher, published_date, published_date_precision,
                            page_count, language, description, cover_url, owner_uid,
                            source_version, deletion_barrier, deleted_at, created_at, update_at, updated_at
                        ) VALUES (
                            %(uid)s, %(title)s, %(author)s, %(isbn)s, %(publisher)s, %(published_date)s,
                            %(published_date_precision)s, %(page_count)s, %(language)s, %(description)s,
                            %(cover_url)s, %(user_uid)s, %(catalog_version)s, false, NULL,
                            %(created_at)s, %(update_at)s, clock_timestamp()
                        ) ON CONFLICT (book_uid) DO NOTHING;
                        """,
                        b,
                    )
                    inserted["book_catalog_projection"] += cur.rowcount
                for lst in tables["listings"]:
                    cur.execute(
                        """
                        INSERT INTO listings (
                            uid, book_uid, seller_uid, price_cents, condition, stock, reserved_stock,
                            flash_stock, status, created_at, update_at
                        ) VALUES (
                            %(uid)s, %(book_uid)s, %(seller_uid)s, %(price_cents)s, %(condition)s,
                            %(stock)s, %(reserved_stock)s, %(flash_stock)s, %(status)s, %(created_at)s, %(update_at)s
                        ) ON CONFLICT (uid) DO NOTHING;
                        """,
                        lst,
                    )
                    inserted["listings"] += cur.rowcount
                for act in tables["flash_activities"]:
                    cur.execute(
                        """
                        INSERT INTO flash_activities (
                            uid, listing_uid, status, generation, admission_mode, price_cents, quota,
                            available, reserved, sold, returned, starts_at, ends_at
                        ) VALUES (
                            %(uid)s, %(listing_uid)s, %(status)s, %(generation)s, %(admission_mode)s,
                            %(price_cents)s, %(quota)s, %(available)s, %(reserved)s, %(sold)s,
                            %(returned)s, %(starts_at)s, %(ends_at)s
                        ) ON CONFLICT (uid) DO NOTHING;
                        """,
                        act,
                    )
                    inserted["flash_activities"] += cur.rowcount
                for freq in tables["flash_requests"]:
                    cur.execute(
                        """
                        INSERT INTO flash_requests (
                            uid, activity_uid, buyer_uid, generation, request_hash, status, order_uid, failure_code
                        ) VALUES (
                            %(uid)s, %(activity_uid)s, %(buyer_uid)s, %(generation)s, %(request_hash)s,
                            %(status)s, %(order_uid)s, %(failure_code)s
                        ) ON CONFLICT (uid) DO NOTHING;
                        """,
                        freq,
                    )
                    inserted["flash_requests"] += cur.rowcount
                for ord_row in tables["orders"]:
                    oid = str(ord_row["uid"])
                    item = items_by_order[oid]
                    rid = reservation_id_for_order(oid)
                    if ord_row["status"] == "PENDING_PAYMENT":
                        res_status = "RESERVED"
                        settled_at = None
                    elif ord_row["status"] == "PAID":
                        res_status = "COMMITTED"
                        settled_at = ord_row["update_at"]
                    else:
                        res_status = "RELEASED"
                        settled_at = ord_row["update_at"]
                    freq = flash_req_by_order.get(oid)
                    cur.execute(
                        """
                        INSERT INTO inventory_reservations (
                            reservation_id, order_uid, buyer_uid, listing_uid, activity_uid, generation,
                            quantity, unit_price_cents, book_uid, seller_uid, book_title, status,
                            cancel_tombstone, failure_code, created_at, updated_at, settled_at
                        ) VALUES (
                            %(reservation_id)s, %(order_uid)s, %(buyer_uid)s, %(listing_uid)s, %(activity_uid)s,
                            %(generation)s, %(quantity)s, %(unit_price_cents)s, %(book_uid)s, %(seller_uid)s,
                            %(book_title)s, %(status)s, false, NULL, %(created_at)s, %(updated_at)s, %(settled_at)s
                        ) ON CONFLICT (reservation_id) DO NOTHING;
                        """,
                        {
                            "reservation_id": rid,
                            "order_uid": ord_row["uid"],
                            "buyer_uid": ord_row["buyer_uid"],
                            "listing_uid": item["listing_uid"],
                            "activity_uid": ord_row["flash_activity_uid"],
                            "generation": freq["generation"] if freq is not None else None,
                            "quantity": item["quantity"],
                            "unit_price_cents": item["unit_price_cents"],
                            "book_uid": item["book_uid"],
                            "seller_uid": item["seller_uid"],
                            "book_title": item["book_title"],
                            "status": res_status,
                            "created_at": ord_row["created_at"],
                            "updated_at": ord_row["update_at"],
                            "settled_at": settled_at,
                        },
                    )
                    inserted["inventory_reservations"] += cur.rowcount
            inv_conn.commit()

        with _pg_connect(order_dsn) as ord_conn:
            with ord_conn.cursor() as cur:
                for ord_row in tables["orders"]:
                    cur.execute(
                        """
                        INSERT INTO orders (
                            uid, buyer_uid, idempotency_key, flash_activity_uid, request_hash, status,
                            created_at, update_at, expires_at
                        ) VALUES (
                            %(uid)s, %(buyer_uid)s, %(idempotency_key)s, %(flash_activity_uid)s,
                            %(request_hash)s, %(status)s, %(created_at)s, %(update_at)s, %(expires_at)s
                        ) ON CONFLICT (uid) DO NOTHING;
                        """,
                        ord_row,
                    )
                    inserted["orders"] += cur.rowcount
                for item in tables["order_items"]:
                    cur.execute(
                        """
                        INSERT INTO order_items (
                            order_uid, listing_uid, book_uid, seller_uid, book_title,
                            unit_price_cents, quantity, total_cents
                        ) VALUES (
                            %(order_uid)s, %(listing_uid)s, %(book_uid)s, %(seller_uid)s, %(book_title)s,
                            %(unit_price_cents)s, %(quantity)s, %(total_cents)s
                        ) ON CONFLICT (order_uid) DO NOTHING;
                        """,
                        item,
                    )
                    inserted["order_items"] += cur.rowcount
                for pay in tables["order_payments"]:
                    cur.execute(
                        """
                        INSERT INTO order_payments (txn_id, order_uid, amount_cents, paid_at)
                        VALUES (%(txn_id)s, %(order_uid)s, %(amount_cents)s, %(paid_at)s)
                        ON CONFLICT (txn_id) DO NOTHING;
                        """,
                        pay,
                    )
                    inserted["order_payments"] += cur.rowcount
                for ord_row in tables["orders"]:
                    oid = str(ord_row["uid"])
                    item = items_by_order[oid]
                    rid = reservation_id_for_order(oid)
                    sid = saga_id_for_order(oid)
                    if ord_row["status"] == "PENDING_PAYMENT":
                        s_status, s_step, s_settle = "ACTIVE_ORDER", "RESERVED", "NONE"
                    elif ord_row["status"] == "PAID":
                        s_status, s_step, s_settle = "COMPLETED", "COMMITTED", "COMMITTED"
                    else:
                        s_status, s_step, s_settle = "COMPLETED", "RELEASED", "RELEASED"
                    cur.execute(
                        """
                        INSERT INTO saga_operations (
                            saga_id, order_uid, reservation_id, kind, buyer_uid, idempotency_key,
                            listing_uid, quantity, request_hash, status, step, settlement_state,
                            failure_code, attempts, next_retry_at, last_error, created_at, updated_at
                        ) VALUES (
                            %(saga_id)s, %(order_uid)s, %(reservation_id)s, %(kind)s, %(buyer_uid)s,
                            %(idempotency_key)s, %(listing_uid)s, %(quantity)s, %(request_hash)s,
                            %(status)s, %(step)s, %(settlement_state)s, NULL, 0, NULL, NULL,
                            %(created_at)s, %(updated_at)s
                        ) ON CONFLICT (order_uid) DO NOTHING;
                        """,
                        {
                            "saga_id": sid,
                            "order_uid": ord_row["uid"],
                            "reservation_id": rid,
                            "kind": "FLASH_ORDER" if ord_row["flash_activity_uid"] is not None else "ORDINARY_ORDER",
                            "buyer_uid": ord_row["buyer_uid"],
                            "idempotency_key": ord_row["idempotency_key"],
                            "listing_uid": item["listing_uid"],
                            "quantity": item["quantity"],
                            "request_hash": ord_row["request_hash"],
                            "status": s_status,
                            "step": s_step,
                            "settlement_state": s_settle,
                            "created_at": ord_row["created_at"],
                            "updated_at": ord_row["update_at"],
                        },
                    )
                    inserted["saga_operations"] += cur.rowcount
            ord_conn.commit()

    rankings: dict[str, Any] = {}
    if cache_redis_url and redis_prefix and not verify_only:
        rankings = seed_demo_rankings(cache_redis_url, redis_prefix, tables["books"])

    # ---- 5-Dimension Strict Fail-Stop Reconciliation ----
    errors: list[str] = []
    counts: dict[str, dict[str, int]] = {}

    with _pg_connect(auth_dsn, read_only=True) as auth_conn:
        with auth_conn.cursor() as cur:
            tgt_users = _fetch_all_dicts(
                cur, "SELECT uid, username, email, is_verified, profile_version FROM users ORDER BY uid;"
            )
    tgt_user_uids = {str(u["uid"]) for u in tgt_users}
    src_user_uids = {str(u["uid"]) for u in tables["users"]}
    miss_users = len(src_user_uids - tgt_user_uids)
    counts["users"] = {"source": len(src_user_uids), "target": len(tgt_user_uids), "missing": miss_users}
    if miss_users != 0:
        errors.append(f"auth_db.users missing {miss_users} rows")

    with _pg_connect(catalog_dsn, read_only=True) as cat_conn:
        with cat_conn.cursor() as cur:
            tgt_books = _fetch_all_dicts(
                cur,
                "SELECT uid, title, author, isbn, publisher, published_date, published_date_precision, "
                "page_count, language, description, cover_url, user_uid, lifecycle_status, catalog_version "
                "FROM books ORDER BY uid;",
            )
            tgt_tags = _fetch_all_dicts(cur, "SELECT uid, name FROM tags ORDER BY uid;")
            tgt_btags = _fetch_all_dicts(cur, "SELECT book_id, tag_id FROM book_tags ORDER BY book_id, tag_id;")
            tgt_reviews = _fetch_all_dicts(cur, "SELECT uid, book_uid, user_uid FROM reviews ORDER BY uid;")
            tgt_favs = _fetch_all_dicts(cur, "SELECT user_uid, book_uid FROM book_favorites ORDER BY user_uid, book_uid;")

    tgt_book_uids = {str(b["uid"]) for b in tgt_books}
    tgt_active_books = [b for b in tgt_books if b["lifecycle_status"] == "ACTIVE"]
    tgt_tag_uids = {str(t["uid"]) for t in tgt_tags}
    for name, src_set, tgt_set in (
        ("books", {str(r["uid"]) for r in tables["books"]}, tgt_book_uids),
        ("tags", {str(r["uid"]) for r in tables["tags"]}, tgt_tag_uids),
        ("reviews", {str(r["uid"]) for r in tables["reviews"]}, {str(r["uid"]) for r in tgt_reviews}),
        (
            "book_tags",
            {(str(r["book_id"]), str(r["tag_id"])) for r in tables["book_tags"]},
            {(str(r["book_id"]), str(r["tag_id"])) for r in tgt_btags},
        ),
        (
            "book_favorites",
            {(str(r["user_uid"]), str(r["book_uid"])) for r in tables["book_favorites"]},
            {(str(r["user_uid"]), str(r["book_uid"])) for r in tgt_favs},
        ),
    ):
        miss = len(src_set - tgt_set)
        counts[name] = {"source": len(src_set), "target": len(tgt_set), "missing": miss}
        if miss != 0:
            errors.append(f"catalog_db.{name} missing {miss} rows")

    with _pg_connect(inventory_dsn, read_only=True) as inv_conn:
        with inv_conn.cursor() as cur:
            tgt_listings = _fetch_all_dicts(
                cur,
                "SELECT uid, book_uid, seller_uid, price_cents, stock, reserved_stock, flash_stock, status "
                "FROM listings ORDER BY uid;",
            )
            tgt_activities = _fetch_all_dicts(
                cur,
                "SELECT uid, listing_uid, status, generation, quota, available, reserved, sold, returned "
                "FROM flash_activities ORDER BY uid;",
            )
            tgt_freq = _fetch_all_dicts(
                cur,
                "SELECT uid, activity_uid, buyer_uid, status, order_uid FROM flash_requests ORDER BY uid;",
            )
            tgt_res = _fetch_all_dicts(
                cur,
                "SELECT reservation_id, order_uid, buyer_uid, listing_uid, activity_uid, quantity, status "
                "FROM inventory_reservations ORDER BY reservation_id;",
            )
            proj_books = _fetch_all_dicts(
                cur,
                "SELECT book_uid AS uid, title, author, isbn, publisher, published_date, "
                "published_date_precision, page_count, language, description, cover_url, source_version "
                "FROM book_catalog_projection WHERE deletion_barrier = false;",
            )
            proj_sellers = _fetch_all_dicts(
                cur,
                "SELECT user_uid AS uid, username, is_verified, source_version FROM seller_projection;",
            )
            cur.execute(
                "SELECT count(*) FROM flash_activities "
                "WHERE quota <> CAST(available AS bigint) + reserved + sold + returned;"
            )
            bad_flash_balance = int(cur.fetchone()[0])
            cur.execute(
                """
                SELECT count(*) FROM listings l
                WHERE l.flash_stock <> COALESCE(
                    (SELECT sum(CAST(a.available AS bigint) + a.reserved) FROM flash_activities a WHERE a.listing_uid = l.uid),
                    0
                );
                """
            )
            bad_listing_flash = int(cur.fetchone()[0])
            cur.execute(
                """
                SELECT count(*) FROM listings l
                WHERE l.reserved_stock <> COALESCE(
                    (SELECT sum(r.quantity) FROM inventory_reservations r
                      WHERE r.listing_uid = l.uid AND r.activity_uid IS NULL AND r.status = 'RESERVED'),
                    0
                );
                """
            )
            bad_listing_reserved = int(cur.fetchone()[0])
            cur.execute(
                """
                SELECT count(*) FROM flash_activities a
                WHERE a.reserved <> COALESCE(
                    (SELECT sum(r.quantity) FROM inventory_reservations r
                      WHERE r.activity_uid = a.uid AND r.status = 'RESERVED'),
                    0
                )
                   OR a.sold <> COALESCE(
                    (SELECT sum(r.quantity) FROM inventory_reservations r
                      WHERE r.activity_uid = a.uid AND r.status = 'COMMITTED'),
                    0
                );
                """
            )
            bad_flash_res = int(cur.fetchone()[0])

    with _pg_connect(order_dsn, read_only=True) as ord_conn:
        with ord_conn.cursor() as cur:
            tgt_orders = _fetch_all_dicts(
                cur, "SELECT uid, buyer_uid, flash_activity_uid, status FROM orders ORDER BY uid;"
            )
            tgt_items = _fetch_all_dicts(
                cur,
                "SELECT order_uid, listing_uid, book_uid, seller_uid, quantity, unit_price_cents, total_cents "
                "FROM order_items ORDER BY order_uid;",
            )
            tgt_pays = _fetch_all_dicts(
                cur, "SELECT txn_id, order_uid, amount_cents FROM order_payments ORDER BY txn_id;"
            )
            tgt_sagas = _fetch_all_dicts(
                cur, "SELECT saga_id, order_uid, reservation_id, status, settlement_state FROM saga_operations ORDER BY saga_id;"
            )

    for name, src_set, tgt_set in (
        ("listings", {str(r["uid"]) for r in tables["listings"]}, {str(r["uid"]) for r in tgt_listings}),
        (
            "flash_activities",
            {str(r["uid"]) for r in tables["flash_activities"]},
            {str(r["uid"]) for r in tgt_activities},
        ),
        (
            "flash_requests",
            {str(r["uid"]) for r in tables["flash_requests"]},
            {str(r["uid"]) for r in tgt_freq},
        ),
        (
            "inventory_reservations",
            {str(reservation_id_for_order(r["uid"])) for r in tables["orders"]},
            {str(r["reservation_id"]) for r in tgt_res},
        ),
        ("orders", {str(r["uid"]) for r in tables["orders"]}, {str(r["uid"]) for r in tgt_orders}),
        (
            "order_items",
            {str(r["order_uid"]) for r in tables["order_items"]},
            {str(r["order_uid"]) for r in tgt_items},
        ),
        (
            "order_payments",
            {str(r["txn_id"]) for r in tables["order_payments"]},
            {str(r["txn_id"]) for r in tgt_pays},
        ),
        (
            "saga_operations",
            {str(r["uid"]) for r in tables["orders"]},
            {str(r["order_uid"]) for r in tgt_sagas if r["order_uid"] is not None},
        ),
    ):
        miss = len(src_set - tgt_set)
        counts[name] = {"source": len(src_set), "target": len(tgt_set), "missing": miss}
        if miss != 0:
            errors.append(f"target {name} missing {miss} rows")

    # Dimension 2: Financials over migrated order IDs
    src_order_uids = {str(r["uid"]) for r in tables["orders"]}
    src_item_sum = sum(int(r["total_cents"]) for r in tables["order_items"])
    src_pay_sum = sum(int(r["amount_cents"]) for r in tables["order_payments"])
    tgt_item_sum = sum(int(r["total_cents"]) for r in tgt_items if str(r["order_uid"]) in src_order_uids)
    tgt_pay_sum = sum(int(r["amount_cents"]) for r in tgt_pays if str(r["order_uid"]) in src_order_uids)
    financials = {
        "source_order_items_total_cents": src_item_sum,
        "target_order_items_total_cents": tgt_item_sum,
        "order_items_delta": tgt_item_sum - src_item_sum,
        "source_order_payments_amount_cents": src_pay_sum,
        "target_order_payments_amount_cents": tgt_pay_sum,
        "order_payments_delta": tgt_pay_sum - src_pay_sum,
    }
    if financials["order_items_delta"] != 0 or financials["order_payments_delta"] != 0:
        errors.append(f"Financial totals mismatch: {financials}")

    # Dimension 3: Inventory & Seeded 3,900-Unit Baseline Conservation
    seeded_listing_uids = {str(r["uid"]) for r in tables["listings"]}
    seeded_inv_units = sum(
        int(r["stock"]) + int(r["reserved_stock"]) + int(r["flash_stock"])
        for r in tgt_listings
        if str(r["uid"]) in seeded_listing_uids
    )
    paid_order_uids = {str(o["uid"]) for o in tgt_orders if o["status"] == "PAID"}
    seeded_paid_units = sum(
        int(i["quantity"])
        for i in tgt_items
        if str(i["order_uid"]) in paid_order_uids and str(i["listing_uid"]) in seeded_listing_uids
    )
    initial_seeded_units = sum(3 + (index * 7) % 8 for index in range(600))
    conservation = {
        "flash_balance_violations": bad_flash_balance,
        "listing_flash_stock_violations": bad_listing_flash,
        "listing_reserved_stock_violations": bad_listing_reserved,
        "flash_reservation_violations": bad_flash_res,
        "seeded_current_inventory_units": seeded_inv_units,
        "seeded_paid_units": seeded_paid_units,
        "seeded_initial_units": initial_seeded_units,
        "seeded_baseline_delta": seeded_inv_units + seeded_paid_units - initial_seeded_units,
    }
    if any(
        conservation[k] != 0
        for k in (
            "flash_balance_violations",
            "listing_flash_stock_violations",
            "listing_reserved_stock_violations",
            "flash_reservation_violations",
        )
    ):
        errors.append(f"Conservation invariant violation: {conservation}")

    # Dimension 4: Cross-Service Referential Integrity & 1:1 Order <-> Reservation <-> Saga Parity
    listings_by_uid = {str(r["uid"]): r for r in tgt_listings}
    res_by_order = {str(r["order_uid"]): r for r in tgt_res if r["order_uid"] is not None}
    saga_by_order = {str(s["order_uid"]): s for s in tgt_sagas if s["order_uid"] is not None}

    orphan_book_owners = sum(
        1 for b in tgt_books if b["user_uid"] is not None and str(b["user_uid"]) not in tgt_user_uids
    )
    orphan_reviews = sum(
        1
        for r in tgt_reviews
        if str(r["book_uid"]) not in tgt_book_uids or str(r["user_uid"]) not in tgt_user_uids
    )
    orphan_favs = sum(
        1
        for f in tgt_favs
        if str(f["book_uid"]) not in tgt_book_uids or str(f["user_uid"]) not in tgt_user_uids
    )
    orphan_listings = sum(
        1
        for lst in tgt_listings
        if str(lst["book_uid"]) not in tgt_book_uids or str(lst["seller_uid"]) not in tgt_user_uids
    )
    orphan_orders = sum(1 for o in tgt_orders if str(o["buyer_uid"]) not in tgt_user_uids)
    orphan_items = sum(1 for i in tgt_items if str(i["listing_uid"]) not in listings_by_uid)

    expected_res_status = {
        "PENDING_PAYMENT": "RESERVED",
        "PAID": "COMMITTED",
        "CANCELLED": "RELEASED",
    }
    order_res_mismatches = 0
    for o in tgt_orders:
        oid = str(o["uid"])
        if o["status"] in ("PROCESSING", "FAILED"):
            continue
        r = res_by_order.get(oid)
        s = saga_by_order.get(oid)
        if r is None or s is None or r["status"] != expected_res_status.get(o["status"]):
            order_res_mismatches += 1

    relations = {
        "orphan_book_owners": orphan_book_owners,
        "orphan_reviews": orphan_reviews,
        "orphan_favorites": orphan_favs,
        "orphan_listings": orphan_listings,
        "orphan_orders": orphan_orders,
        "orphan_order_items": orphan_items,
        "order_reservation_saga_mismatches": order_res_mismatches,
    }
    if any(v != 0 for v in relations.values()):
        errors.append(f"Cross-service relation mismatch: {relations}")

    # Dimension 5: Read Projection SHA-256 Parity
    exp_books = {str(b["uid"]): _book_fp(b) for b in tgt_active_books}
    act_books = {str(b["uid"]): _book_fp(b) for b in proj_books}
    exp_sellers = {str(u["uid"]): _seller_fp(u) for u in tgt_users}
    act_sellers = {str(u["uid"]): _seller_fp(u) for u in proj_sellers}

    missing_proj_books = len(exp_books.keys() - act_books.keys())
    mismatched_proj_books = sum(1 for k in (exp_books.keys() & act_books.keys()) if exp_books[k] != act_books[k])
    missing_proj_sellers = len(exp_sellers.keys() - act_sellers.keys())
    mismatched_proj_sellers = sum(
        1 for k in (exp_sellers.keys() & act_sellers.keys()) if exp_sellers[k] != act_sellers[k]
    )
    projections = {
        "books_expected": len(exp_books),
        "books_actual_active": len(act_books),
        "books_missing": missing_proj_books,
        "books_mismatched": mismatched_proj_books,
        "sellers_expected": len(exp_sellers),
        "sellers_actual": len(act_sellers),
        "sellers_missing": missing_proj_sellers,
        "sellers_mismatched": mismatched_proj_sellers,
    }
    if missing_proj_books or mismatched_proj_books or missing_proj_sellers or mismatched_proj_sellers:
        errors.append(f"Read projection mismatch: {projections}")

    return {
        "ok": len(errors) == 0,
        "verify_only": verify_only,
        "source_preflight": snapshot.get("preflight"),
        "source_fingerprints": snapshot.get("fingerprints"),
        "inserted": inserted,
        "counts": counts,
        "financials": financials,
        "conservation": conservation,
        "relations": relations,
        "projections": projections,
        "rankings": rankings,
        "errors": errors,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--extract-only", type=Path, help="Extract monolith snapshot to private JSON path")
    parser.add_argument("--snapshot-file", type=Path, help="Load snapshot from private JSON file instead of source DSN")
    parser.add_argument("--save-snapshot", type=Path, help="Save extracted snapshot to private JSON file (0600)")
    parser.add_argument("--verify-only", action="store_true")
    parser.add_argument("--inspect-source", action="store_true")
    parser.add_argument("--source-dsn", default=os.environ.get("BT3_DEMO_SOURCE_DSN", ""))
    parser.add_argument("--auth-dsn", default=os.environ.get("BT3_AUTH_DSN", ""))
    parser.add_argument("--catalog-dsn", default=os.environ.get("BT3_CATALOG_DSN", ""))
    parser.add_argument("--inventory-dsn", default=os.environ.get("BT3_INVENTORY_DSN", ""))
    parser.add_argument("--order-dsn", default=os.environ.get("BT3_ORDER_DSN", ""))
    parser.add_argument("--cache-redis-url", default=os.environ.get("BT3_CACHE_REDIS_URL", ""))
    parser.add_argument("--redis-prefix", default=os.environ.get("BT3_REDIS_KEY_PREFIX", ""))
    args = parser.parse_args()

    if args.inspect_source:
        snap = extract_monolith_snapshot(args.source_dsn)
        out = {k: v for k, v in snap.items() if k != "tables"}
        print(json.dumps(out, ensure_ascii=False))
        return 0 if snap.get("ok") else 1

    if args.extract_only:
        snap = extract_monolith_snapshot(args.source_dsn)
        if not snap.get("ok"):
            print(json.dumps(snap, ensure_ascii=False), file=sys.stderr)
            return 1
        save_private_snapshot(snap, args.extract_only)
        print(json.dumps({k: v for k, v in snap.items() if k != "tables"}, ensure_ascii=False))
        return 0

    if args.snapshot_file:
        snap = load_private_snapshot(args.snapshot_file)
    else:
        snap = extract_monolith_snapshot(args.source_dsn)
        if not snap.get("ok"):
            print(json.dumps(snap, ensure_ascii=False), file=sys.stderr)
            return 1
        if args.save_snapshot:
            save_private_snapshot(snap, args.save_snapshot)

    report = import_and_reconcile_four_services(
        snapshot=snap,
        auth_dsn=args.auth_dsn,
        catalog_dsn=args.catalog_dsn,
        inventory_dsn=args.inventory_dsn,
        order_dsn=args.order_dsn,
        cache_redis_url=args.cache_redis_url,
        redis_prefix=args.redis_prefix,
        verify_only=args.verify_only,
    )
    print(json.dumps(report, ensure_ascii=False))
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
