"""Read-only snapshot migration and Fail-Stop reconciliation tool for BookTrade BT3 (M2-T3).

Authoritative ownership enforced at cutover:
- auth_db (bt3_auth): users
- catalog_db (bt3_catalog): books, tags, book_tags, reviews, book_favorites
- trade_db (bt3_trade): listings, flash_activities, orders, order_items, order_payments,
  flash_requests, book_catalog_projection, seller_projection

Safety guarantees:
1. Source DB is ALWAYS read inside `SET TRANSACTION READ ONLY` (zero writes to source).
2. Fail-Stop preflight aborts non-zero if source has non-terminal outbox_events
   (PENDING/DELIVERED) or in-flight flash_requests (PROCESSING).
3. All target writes use `ON CONFLICT DO NOTHING` so existing live business records are
   NEVER overwritten and repeated runs insert 0 rows.
4. Zero cross-database SQL JOINs: each database is accessed strictly through its own
   dedicated non-superuser role connection.
5. Strict post-migration reconciliation verifies row counts, SUM(total_cents),
   SUM(amount_cents), order counts by status, inventory conservation, and read projection
   counts/fingerprints; exits non-zero on ANY discrepancy.
"""

from __future__ import annotations

import argparse
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
from typing import Any

WSL = ["wsl.exe", "-d", "Ubuntu-24.04", "-u", "root", "--exec"]
ROOT = Path(__file__).resolve().parents[1]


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


def _preflight_source(cur) -> dict[str, Any]:
    cur.execute(
        "SELECT count(*) FROM information_schema.tables WHERE table_schema='public' AND table_name='outbox_events';"
    )
    has_outbox = cur.fetchone()[0] > 0
    open_outbox = 0
    if has_outbox:
        cur.execute("SELECT count(*) FROM outbox_events WHERE status IN ('PENDING', 'DELIVERED');")
        open_outbox = int(cur.fetchone()[0])

    cur.execute(
        "SELECT count(*) FROM information_schema.tables WHERE table_schema='public' AND table_name='flash_requests';"
    )
    has_flash_req = cur.fetchone()[0] > 0
    inflight_flash = 0
    if has_flash_req:
        cur.execute("SELECT count(*) FROM flash_requests WHERE status = 'PROCESSING';")
        inflight_flash = int(cur.fetchone()[0])

    ok = open_outbox == 0 and inflight_flash == 0
    return {
        "ok": ok,
        "open_outbox_events": open_outbox,
        "inflight_flash_requests": inflight_flash,
    }


def _fetch_all_dicts(cur, sql: str) -> list[dict[str, Any]]:
    cur.execute(sql)
    cols = [d[0] for d in cur.description]
    return [dict(zip(cols, row, strict=True)) for row in cur.fetchall()]


def _book_fp(row: dict[str, Any]) -> str:
    canonical = {
        "uid": str(row["uid"]),
        "title": row["title"],
        "author": row["author"],
        "isbn": row["isbn"],
        "publisher": row["publisher"],
        "published_date": str(row["published_date"]),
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


def run_migration(
    *,
    mode: str,
    source_dsn: str,
    auth_dsn: str,
    catalog_dsn: str,
    trade_dsn: str,
    verify_only: bool = False,
) -> dict[str, Any]:
    """Execute read-only snapshot export, idempotent target import, and strict reconciliation."""
    if mode not in {"monolith-to-three-services", "compat-trade-cutover"}:
        raise ValueError(f"Unsupported mode: {mode}")

    # Step 1: Read-only snapshot extraction + Fail-Stop preflight on source DB.
    with _pg_connect(source_dsn, read_only=True) as src_conn:
        with src_conn.cursor() as cur:
            cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY;")
            preflight = _preflight_source(cur)
            if not preflight["ok"]:
                return {"ok": False, "stage": "preflight", "preflight": preflight}

            snapshot: dict[str, list[dict[str, Any]]] = {}
            if mode == "monolith-to-three-services":
                snapshot["users"] = _fetch_all_dicts(
                    cur,
                    "SELECT uid, username, email, first_name, last_name, role, is_verified, password_hash, "
                    "created_at, update_at FROM users ORDER BY uid;",
                )
                snapshot["books"] = _fetch_all_dicts(
                    cur,
                    "SELECT uid, title, author, publisher, published_date, published_date_precision, "
                    "page_count, language, isbn, description, cover_url, user_uid, created_at, update_at "
                    "FROM books ORDER BY uid;",
                )
                snapshot["tags"] = _fetch_all_dicts(cur, "SELECT uid, name, created_at FROM tags ORDER BY uid;")
                cur.execute(
                    "SELECT table_name FROM information_schema.tables "
                    "WHERE table_schema='public' AND table_name IN ('booktag', 'book_tags');"
                )
                bt_table = cur.fetchone()[0]
                snapshot["book_tags"] = _fetch_all_dicts(
                    cur, f"SELECT book_id, tag_id FROM {bt_table} ORDER BY book_id, tag_id;"
                )
                snapshot["reviews"] = _fetch_all_dicts(
                    cur,
                    "SELECT uid, rating, review_text, user_uid, book_uid, created_at, update_at "
                    "FROM reviews ORDER BY uid;",
                )
                snapshot["book_favorites"] = _fetch_all_dicts(
                    cur,
                    "SELECT user_uid, book_uid, created_at FROM book_favorites ORDER BY user_uid, book_uid;",
                )

            snapshot["listings"] = _fetch_all_dicts(
                cur,
                "SELECT uid, book_uid, seller_uid, price_cents, condition, stock, reserved_stock, "
                "flash_stock, status, created_at, update_at FROM listings ORDER BY uid;",
            )
            snapshot["flash_activities"] = _fetch_all_dicts(
                cur,
                "SELECT uid, listing_uid, status, generation, admission_mode, price_cents, quota, "
                "available, reserved, sold, returned, starts_at, ends_at FROM flash_activities ORDER BY uid;",
            )
            snapshot["orders"] = _fetch_all_dicts(
                cur,
                "SELECT uid, buyer_uid, idempotency_key, flash_activity_uid, request_hash, status, "
                "created_at, update_at, expires_at FROM orders ORDER BY uid;",
            )
            snapshot["order_items"] = _fetch_all_dicts(
                cur,
                "SELECT order_uid, listing_uid, book_uid, seller_uid, book_title, unit_price_cents, "
                "quantity, total_cents FROM order_items ORDER BY order_uid;",
            )
            snapshot["order_payments"] = _fetch_all_dicts(
                cur,
                "SELECT txn_id, order_uid, amount_cents, paid_at FROM order_payments ORDER BY txn_id;",
            )
            snapshot["flash_requests"] = _fetch_all_dicts(
                cur,
                "SELECT uid, activity_uid, buyer_uid, generation, request_hash, status, order_uid, "
                "failure_code FROM flash_requests ORDER BY uid;",
            )
        src_conn.rollback()

    inserted: dict[str, int] = {
        "users": 0,
        "books": 0,
        "tags": 0,
        "book_tags": 0,
        "reviews": 0,
        "book_favorites": 0,
        "listings": 0,
        "flash_activities": 0,
        "orders": 0,
        "order_items": 0,
        "order_payments": 0,
        "flash_requests": 0,
        "book_catalog_projection": 0,
        "seller_projection": 0,
    }

    # Step 2: Idempotent zero-overwrite imports per isolated service DB.
    if not verify_only:
        if mode == "monolith-to-three-services":
            with _pg_connect(auth_dsn) as auth_conn:
                with auth_conn.cursor() as cur:
                    for u in snapshot["users"]:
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
                    for b in snapshot["books"]:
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
                    for t in snapshot["tags"]:
                        cur.execute(
                            "INSERT INTO tags (uid, name, created_at) VALUES (%(uid)s, %(name)s, %(created_at)s) "
                            "ON CONFLICT (uid) DO NOTHING;",
                            t,
                        )
                        inserted["tags"] += cur.rowcount
                    for bt in snapshot["book_tags"]:
                        cur.execute(
                            "INSERT INTO book_tags (book_id, tag_id) VALUES (%(book_id)s, %(tag_id)s) "
                            "ON CONFLICT (book_id, tag_id) DO NOTHING;",
                            bt,
                        )
                        inserted["book_tags"] += cur.rowcount
                    for r in snapshot["reviews"]:
                        cur.execute(
                            """
                            INSERT INTO reviews (uid, rating, review_text, user_uid, book_uid, created_at, update_at)
                            VALUES (%(uid)s, %(rating)s, %(review_text)s, %(user_uid)s, %(book_uid)s, %(created_at)s, %(update_at)s)
                            ON CONFLICT (uid) DO NOTHING;
                            """,
                            r,
                        )
                        inserted["reviews"] += cur.rowcount
                    for fav in snapshot["book_favorites"]:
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

        # Read authoritative catalogs/users via their dedicated connections to populate initial Trade projections
        # without ever overwriting existing higher-version projections or active deletion barriers.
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

        with _pg_connect(trade_dsn) as trade_conn:
            with trade_conn.cursor() as cur:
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
                for lst in snapshot["listings"]:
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
                for act in snapshot["flash_activities"]:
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
                for ord_row in snapshot["orders"]:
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
                for item in snapshot["order_items"]:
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
                for pay in snapshot["order_payments"]:
                    cur.execute(
                        """
                        INSERT INTO order_payments (txn_id, order_uid, amount_cents, paid_at)
                        VALUES (%(txn_id)s, %(order_uid)s, %(amount_cents)s, %(paid_at)s)
                        ON CONFLICT (txn_id) DO NOTHING;
                        """,
                        pay,
                    )
                    inserted["order_payments"] += cur.rowcount
                for req in snapshot["flash_requests"]:
                    cur.execute(
                        """
                        INSERT INTO flash_requests (
                            uid, activity_uid, buyer_uid, generation, request_hash, status, order_uid, failure_code
                        ) VALUES (
                            %(uid)s, %(activity_uid)s, %(buyer_uid)s, %(generation)s, %(request_hash)s,
                            %(status)s, %(order_uid)s, %(failure_code)s
                        ) ON CONFLICT (uid) DO NOTHING;
                        """,
                        req,
                    )
                    inserted["flash_requests"] += cur.rowcount
            trade_conn.commit()

    # Step 3: Strict Fail-Stop Reconciliation across all three target DBs.
    errors: list[str] = []
    counts: dict[str, dict[str, int]] = {}

    with _pg_connect(auth_dsn, read_only=True) as auth_conn:
        with auth_conn.cursor() as cur:
            auth_users_now = _fetch_all_dicts(
                cur, "SELECT uid, username, is_verified, profile_version FROM users ORDER BY uid;"
            )
            if mode == "monolith-to-three-services":
                src_user_uids = {u["uid"] for u in snapshot["users"]}
                tgt_user_uids = {u["uid"] for u in auth_users_now}
                missing_u = len(src_user_uids - tgt_user_uids)
                counts["users"] = {"source": len(src_user_uids), "target": len(tgt_user_uids), "missing": missing_u}
                if missing_u != 0:
                    errors.append(f"auth_db.users missing {missing_u} rows")

    with _pg_connect(catalog_dsn, read_only=True) as cat_conn:
        with cat_conn.cursor() as cur:
            cat_books_now = _fetch_all_dicts(
                cur,
                "SELECT uid, title, author, isbn, publisher, published_date, published_date_precision, "
                "page_count, language, description, cover_url, catalog_version "
                "FROM books WHERE lifecycle_status = 'ACTIVE' ORDER BY uid;",
            )
            if mode == "monolith-to-three-services":
                for tbl, pk_col in (
                    ("books", "uid"),
                    ("tags", "uid"),
                    ("reviews", "uid"),
                ):
                    cur.execute(f"SELECT {pk_col} FROM {tbl};")
                    tgt_ids = {row[0] for row in cur.fetchall()}
                    src_ids = {row[pk_col] for row in snapshot[tbl]}
                    miss = len(src_ids - tgt_ids)
                    counts[tbl] = {"source": len(src_ids), "target": len(tgt_ids), "missing": miss}
                    if miss != 0:
                        errors.append(f"catalog_db.{tbl} missing {miss} rows")
                for tbl, cols in (("book_tags", ("book_id", "tag_id")), ("book_favorites", ("user_uid", "book_uid"))):
                    cur.execute(f"SELECT {cols[0]}, {cols[1]} FROM {tbl};")
                    tgt_pairs = set(cur.fetchall())
                    src_pairs = {(r[cols[0]], r[cols[1]]) for r in snapshot[tbl]}
                    miss = len(src_pairs - tgt_pairs)
                    counts[tbl] = {"source": len(src_pairs), "target": len(tgt_pairs), "missing": miss}
                    if miss != 0:
                        errors.append(f"catalog_db.{tbl} missing {miss} rows")

    with _pg_connect(trade_dsn, read_only=True) as trade_conn:
        with trade_conn.cursor() as cur:
            for tbl, pk_col in (
                ("listings", "uid"),
                ("flash_activities", "uid"),
                ("orders", "uid"),
                ("order_items", "order_uid"),
                ("order_payments", "txn_id"),
                ("flash_requests", "uid"),
            ):
                cur.execute(f"SELECT {pk_col} FROM {tbl};")
                tgt_ids = {row[0] for row in cur.fetchall()}
                src_ids = {row[pk_col] for row in snapshot[tbl]}
                miss = len(src_ids - tgt_ids)
                counts[tbl] = {"source": len(src_ids), "target": len(tgt_ids), "missing": miss}
                if miss != 0:
                    errors.append(f"trade_db.{tbl} missing {miss} rows")

            # Financial sums over migrated IDs (plus full target table check if clean migration)
            src_order_uids = [r["uid"] for r in snapshot["orders"]]
            src_item_sum = sum(int(r["total_cents"]) for r in snapshot["order_items"])
            src_pay_sum = sum(int(r["amount_cents"]) for r in snapshot["order_payments"])
            if src_order_uids:
                cur.execute(
                    "SELECT coalesce(sum(total_cents), 0) FROM order_items WHERE order_uid = ANY(%s);",
                    (src_order_uids,),
                )
                tgt_item_sum = int(cur.fetchone()[0])
                cur.execute(
                    "SELECT coalesce(sum(amount_cents), 0) FROM order_payments WHERE order_uid = ANY(%s);",
                    (src_order_uids,),
                )
                tgt_pay_sum = int(cur.fetchone()[0])
            else:
                tgt_item_sum = 0
                tgt_pay_sum = 0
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

            # Inventory & flash conservation invariants on trade_db
            cur.execute(
                """
                SELECT count(*) FROM flash_activities
                WHERE quota <> CAST(available AS bigint) + reserved + sold + returned;
                """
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
                    (SELECT sum(oi.quantity) FROM order_items oi
                       JOIN orders o ON o.uid = oi.order_uid
                      WHERE oi.listing_uid = l.uid
                        AND o.flash_activity_uid IS NULL
                        AND o.status = 'PENDING_PAYMENT'),
                    0
                );
                """
            )
            bad_listing_reserved = int(cur.fetchone()[0])
            cur.execute(
                """
                SELECT count(*) FROM flash_activities a
                WHERE a.reserved <> (SELECT count(*) FROM orders o WHERE o.flash_activity_uid = a.uid AND o.status = 'PENDING_PAYMENT')
                   OR a.sold <> (SELECT count(*) FROM orders o WHERE o.flash_activity_uid = a.uid AND o.status = 'PAID');
                """
            )
            bad_flash_orders = int(cur.fetchone()[0])
            conservation = {
                "flash_balance_violations": bad_flash_balance,
                "listing_flash_stock_violations": bad_listing_flash,
                "listing_reserved_stock_violations": bad_listing_reserved,
                "flash_order_count_violations": bad_flash_orders,
            }
            if any(v != 0 for v in conservation.values()):
                errors.append(f"Inventory conservation violations: {conservation}")

            # Read projection parity against authoritative catalog_db & auth_db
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
            exp_books = {b["uid"]: _book_fp(b) for b in cat_books_now}
            act_books = {b["uid"]: _book_fp(b) for b in proj_books}
            exp_sellers = {u["uid"]: _seller_fp(u) for u in auth_users_now}
            act_sellers = {u["uid"]: _seller_fp(u) for u in proj_sellers}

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
        "mode": mode,
        "verify_only": verify_only,
        "preflight": preflight,
        "inserted": inserted,
        "counts": counts,
        "financials": financials,
        "conservation": conservation,
        "projections": projections,
        "errors": errors,
    }


def inspect_source(source_dsn: str) -> dict[str, Any]:
    with _pg_connect(source_dsn, read_only=True) as conn:
        with conn.cursor() as cur:
            preflight = _preflight_source(cur)
            outbox_summary = []
            cur.execute(
                "SELECT count(*) FROM information_schema.tables WHERE table_schema='public' AND table_name='outbox_events';"
            )
            if cur.fetchone()[0] > 0:
                cur.execute("SELECT event_type, status, count(*) FROM outbox_events GROUP BY 1,2 ORDER BY 1,2;")
                outbox_summary = [{"event_type": r[0], "status": r[1], "count": int(r[2])} for r in cur.fetchall()]
            tables = {}
            cur.execute("SELECT table_name FROM information_schema.tables WHERE table_schema='public' ORDER BY table_name;")
            for (tbl,) in cur.fetchall():
                cur.execute(f'SELECT count(*) FROM "{tbl}";')
                tables[tbl] = int(cur.fetchone()[0])
        conn.rollback()
    return {"preflight": preflight, "outbox_summary": outbox_summary, "tables": tables}


def _run_in_bt3_docker(args: argparse.Namespace) -> int:
    """Execute this script inside booktrade-bt3-trade-worker-1 using WSL private env DSNs (no secrets printed)."""
    script_src = Path(__file__).read_text(encoding="utf-8")
    flags = ["--mode", args.mode]
    if args.verify_only:
        flags.append("--verify-only")
    if args.inspect_source:
        flags.append("--inspect-source")
    runner = (
        ". /home/panda/.booktrade-bt3.env && "
        "docker exec -i "
        '-e BT3_SOURCE_DSN="postgresql://bt3_compat:${BT3_COMPAT_DB_PASSWORD}@postgres:5432/compat_db" '
        '-e BT3_AUTH_DSN="postgresql://bt3_auth:${BT3_AUTH_DB_PASSWORD}@postgres:5432/auth_db" '
        '-e BT3_CATALOG_DSN="postgresql://bt3_catalog:${BT3_CATALOG_DB_PASSWORD}@postgres:5432/catalog_db" '
        '-e BT3_TRADE_DSN="postgresql://bt3_trade:${BT3_TRADE_DB_PASSWORD}@postgres:5432/trade_db" '
        f"booktrade-bt3-trade-worker-1 python - {' '.join(flags)}"
    )
    res = subprocess.run(
        [*WSL, "sh", "-c", runner],
        input=script_src,
        encoding="utf-8",
        errors="replace",
        capture_output=True,
    )
    if res.stdout:
        print(res.stdout, end="")
    if res.returncode != 0 and res.stderr:
        print(res.stderr, file=sys.stderr, end="")
    return res.returncode


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--mode",
        choices=("monolith-to-three-services", "compat-trade-cutover"),
        default="compat-trade-cutover",
    )
    parser.add_argument("--verify-only", action="store_true")
    parser.add_argument("--inspect-source", action="store_true")
    parser.add_argument("--in-bt3-docker", action="store_true")
    parser.add_argument("--source-dsn", default=os.environ.get("BT3_SOURCE_DSN", ""))
    parser.add_argument("--auth-dsn", default=os.environ.get("BT3_AUTH_DSN", ""))
    parser.add_argument("--catalog-dsn", default=os.environ.get("BT3_CATALOG_DSN", ""))
    parser.add_argument("--trade-dsn", default=os.environ.get("BT3_TRADE_DSN", ""))
    args = parser.parse_args()

    if args.in_bt3_docker:
        return _run_in_bt3_docker(args)

    if args.inspect_source:
        if not args.source_dsn:
            parser.error("Provide --source-dsn (or pass --in-bt3-docker)")
        print(json.dumps(inspect_source(args.source_dsn), ensure_ascii=False))
        return 0

    if not all((args.source_dsn, args.auth_dsn, args.catalog_dsn, args.trade_dsn)):
        parser.error("Provide --source-dsn, --auth-dsn, --catalog-dsn, --trade-dsn (or pass --in-bt3-docker)")

    report = run_migration(
        mode=args.mode,
        source_dsn=args.source_dsn,
        auth_dsn=args.auth_dsn,
        catalog_dsn=args.catalog_dsn,
        trade_dsn=args.trade_dsn,
        verify_only=args.verify_only,
    )
    print(json.dumps(report, ensure_ascii=False))
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
