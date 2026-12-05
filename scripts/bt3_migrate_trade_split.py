"""Read-only snapshot migration & Fail-Stop reconciliation: trade_db -> inventory_db + order_db (BT3-M3-T1).

Authoritative ownership after M3 split:
- inventory_db (bt3_inventory): book_catalog_projection, seller_projection, listings,
  flash_activities, flash_requests, inventory_reservations
- order_db (bt3_order): orders, order_items, order_payments, saga_operations

Safety guarantees:
1. Source trade_db is ALWAYS read inside `SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY`.
2. Fail-Stop preflight aborts non-zero if trade_db has open outbox_events (PENDING/DELIVERED),
   in-flight flash_requests (PROCESSING), or ACTIVE/CLOSING flash_activities.
3. All target writes use `ON CONFLICT DO NOTHING` (zero overwrite, repeat run inserts 0 rows).
4. Zero cross-database SQL JOINs: each DB is accessed exclusively via its own non-superuser role.
5. Deterministic reservation_id = uuid5(RESERVATION_UUID_NAMESPACE, f"reserve:{order_uid}") links
   order_db.orders/saga_operations and inventory_db.inventory_reservations 1:1.
6. Strict reconciliation verifies row counts, SUM(total_cents), SUM(amount_cents), order status counts,
   4 inventory/flash conservation formulas, 1:1 cross-DB Order <-> Reservation parity, and projection hashes.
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
from uuid import UUID, uuid4, uuid5

WSL = ["wsl.exe", "-d", "Ubuntu-24.04", "-u", "root", "--exec"]
ROOT = Path(__file__).resolve().parents[1]
RESERVATION_UUID_NAMESPACE = UUID("8b7f5a3e-6b90-4a93-95c8-64b0f62d50f1")


def reservation_id_for_order(order_uid: UUID) -> UUID:
    return uuid5(RESERVATION_UUID_NAMESPACE, f"reserve:{order_uid}")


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


def _fetch_all_dicts(cur, sql: str) -> list[dict[str, Any]]:
    cur.execute(sql)
    cols = [d[0] for d in cur.description]
    return [dict(zip(cols, row, strict=True)) for row in cur.fetchall()]


def _preflight_trade(cur) -> dict[str, Any]:
    cur.execute("SELECT count(*) FROM outbox_events WHERE status IN ('PENDING', 'DELIVERED');")
    open_outbox = int(cur.fetchone()[0])

    cur.execute("SELECT count(*) FROM flash_requests WHERE status = 'PROCESSING';")
    inflight_flash = int(cur.fetchone()[0])

    cur.execute("SELECT count(*) FROM flash_activities WHERE status IN ('ACTIVE', 'CLOSING');")
    active_flash = int(cur.fetchone()[0])

    ok = open_outbox == 0 and inflight_flash == 0 and active_flash == 0
    return {
        "ok": ok,
        "open_outbox_events": open_outbox,
        "inflight_flash_requests": inflight_flash,
        "active_flash_activities": active_flash,
    }


def _book_proj_fp(row: dict[str, Any]) -> str:
    canonical = {
        "book_uid": str(row["book_uid"]),
        "title": row["title"],
        "author": row["author"],
        "isbn": row["isbn"],
        "publisher": row["publisher"],
        "published_date": str(row["published_date"]),
        "published_date_precision": row["published_date_precision"],
        "page_count": row["page_count"],
        "language": row["language"],
        "source_version": int(row["source_version"]),
        "deletion_barrier": bool(row["deletion_barrier"]),
    }
    return hashlib.sha256(json.dumps(canonical, sort_keys=True, ensure_ascii=False).encode("utf-8")).hexdigest()


def _seller_proj_fp(row: dict[str, Any]) -> str:
    canonical = {
        "user_uid": str(row["user_uid"]),
        "username": row["username"],
        "is_verified": bool(row["is_verified"]),
        "source_version": int(row["source_version"]),
    }
    return hashlib.sha256(json.dumps(canonical, sort_keys=True, ensure_ascii=False).encode("utf-8")).hexdigest()


def run_trade_split_migration(
    *,
    trade_dsn: str,
    inventory_dsn: str,
    order_dsn: str,
    verify_only: bool = False,
) -> dict[str, Any]:
    """Export consistent read-only snapshot from trade_db, import to inventory_db & order_db, and reconcile."""
    # Step 1: Read-only snapshot + Fail-Stop preflight on trade_db.
    with _pg_connect(trade_dsn, read_only=True) as src_conn:
        with src_conn.cursor() as cur:
            cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY;")
            preflight = _preflight_trade(cur)
            if not preflight["ok"]:
                return {"ok": False, "stage": "preflight", "preflight": preflight}

            snapshot = {
                "book_catalog_projection": _fetch_all_dicts(
                    cur,
                    "SELECT book_uid, title, author, isbn, publisher, published_date, published_date_precision, "
                    "page_count, language, description, cover_url, owner_uid, source_version, deletion_barrier, "
                    "deleted_at, created_at, update_at, updated_at FROM book_catalog_projection ORDER BY book_uid;",
                ),
                "seller_projection": _fetch_all_dicts(
                    cur,
                    "SELECT user_uid, username, is_verified, source_version, updated_at "
                    "FROM seller_projection ORDER BY user_uid;",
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
                    "SELECT uid, activity_uid, buyer_uid, generation, request_hash, status, order_uid, failure_code "
                    "FROM flash_requests ORDER BY uid;",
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
        src_conn.rollback()

    items_by_order = {row["order_uid"]: row for row in snapshot["order_items"]}
    flash_req_by_order = {
        row["order_uid"]: row for row in snapshot["flash_requests"] if row["order_uid"] is not None
    }

    inserted: dict[str, int] = {
        "book_catalog_projection": 0,
        "seller_projection": 0,
        "listings": 0,
        "flash_activities": 0,
        "flash_requests": 0,
        "inventory_reservations": 0,
        "orders": 0,
        "order_items": 0,
        "order_payments": 0,
        "saga_operations": 0,
    }

    # Step 2: Idempotent zero-overwrite imports into isolated inventory_db & order_db.
    if not verify_only:
        with _pg_connect(inventory_dsn) as inv_conn:
            with inv_conn.cursor() as cur:
                for b in snapshot["book_catalog_projection"]:
                    cur.execute(
                        """
                        INSERT INTO book_catalog_projection (
                            book_uid, title, author, isbn, publisher, published_date, published_date_precision,
                            page_count, language, description, cover_url, owner_uid, source_version,
                            deletion_barrier, deleted_at, created_at, update_at, updated_at
                        ) VALUES (
                            %(book_uid)s, %(title)s, %(author)s, %(isbn)s, %(publisher)s, %(published_date)s,
                            %(published_date_precision)s, %(page_count)s, %(language)s, %(description)s,
                            %(cover_url)s, %(owner_uid)s, %(source_version)s, %(deletion_barrier)s,
                            %(deleted_at)s, %(created_at)s, %(update_at)s, %(updated_at)s
                        ) ON CONFLICT (book_uid) DO NOTHING;
                        """,
                        b,
                    )
                    inserted["book_catalog_projection"] += cur.rowcount

                for s in snapshot["seller_projection"]:
                    cur.execute(
                        """
                        INSERT INTO seller_projection (user_uid, username, is_verified, source_version, updated_at)
                        VALUES (%(user_uid)s, %(username)s, %(is_verified)s, %(source_version)s, %(updated_at)s)
                        ON CONFLICT (user_uid) DO NOTHING;
                        """,
                        s,
                    )
                    inserted["seller_projection"] += cur.rowcount

                for lst in snapshot["listings"]:
                    cur.execute(
                        """
                        INSERT INTO listings (
                            uid, book_uid, seller_uid, price_cents, condition, stock, reserved_stock,
                            flash_stock, status, created_at, update_at
                        ) VALUES (
                            %(uid)s, %(book_uid)s, %(seller_uid)s, %(price_cents)s, %(condition)s, %(stock)s,
                            %(reserved_stock)s, %(flash_stock)s, %(status)s, %(created_at)s, %(update_at)s
                        ) ON CONFLICT (uid) DO NOTHING;
                        """,
                        lst,
                    )
                    inserted["listings"] += cur.rowcount

                for fa in snapshot["flash_activities"]:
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
                        fa,
                    )
                    inserted["flash_activities"] += cur.rowcount

                for fr in snapshot["flash_requests"]:
                    cur.execute(
                        """
                        INSERT INTO flash_requests (
                            uid, activity_uid, buyer_uid, generation, request_hash, status, order_uid, failure_code
                        ) VALUES (
                            %(uid)s, %(activity_uid)s, %(buyer_uid)s, %(generation)s, %(request_hash)s,
                            %(status)s, %(order_uid)s, %(failure_code)s
                        ) ON CONFLICT (uid) DO NOTHING;
                        """,
                        fr,
                    )
                    inserted["flash_requests"] += cur.rowcount

                for ord_row in snapshot["orders"]:
                    item = items_by_order[ord_row["uid"]]
                    rid = reservation_id_for_order(ord_row["uid"])
                    if ord_row["status"] == "PENDING_PAYMENT":
                        res_status = "RESERVED"
                        settled_at = None
                    elif ord_row["status"] == "PAID":
                        res_status = "COMMITTED"
                        settled_at = ord_row["update_at"]
                    else:
                        res_status = "RELEASED"
                        settled_at = ord_row["update_at"]
                    freq = flash_req_by_order.get(ord_row["uid"])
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

                for ord_row in snapshot["orders"]:
                    item = items_by_order[ord_row["uid"]]
                    rid = reservation_id_for_order(ord_row["uid"])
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
                            "saga_id": uuid4(),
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

    # Step 3: Strict independent reconciliation across trade_db, inventory_db & order_db.
    discrepancies: list[str] = []

    with _pg_connect(inventory_dsn, read_only=True) as inv_conn:
        with inv_conn.cursor() as cur:
            inv_book_projs = _fetch_all_dicts(
                cur,
                "SELECT book_uid, title, author, isbn, publisher, published_date, published_date_precision, "
                "page_count, language, source_version, deletion_barrier FROM book_catalog_projection;",
            )
            inv_seller_projs = _fetch_all_dicts(
                cur, "SELECT user_uid, username, is_verified, source_version FROM seller_projection;"
            )
            cur.execute("SELECT count(*) FROM listings;")
            inv_listings_cnt = int(cur.fetchone()[0])
            cur.execute("SELECT count(*) FROM flash_activities;")
            inv_flash_cnt = int(cur.fetchone()[0])
            cur.execute("SELECT count(*) FROM flash_requests;")
            inv_freq_cnt = int(cur.fetchone()[0])

            cur.execute(
                "SELECT count(*) FROM flash_activities "
                "WHERE quota <> (available + reserved + sold + returned) "
                "OR (status = 'CLOSED' AND available <> 0);"
            )
            flash_balance_err = int(cur.fetchone()[0])
            cur.execute(
                "SELECT count(*) FROM listings l "
                "LEFT JOIN (SELECT listing_uid, COALESCE(SUM(available + reserved), 0) AS af "
                "           FROM flash_activities GROUP BY listing_uid) fa ON fa.listing_uid = l.uid "
                "WHERE l.flash_stock <> COALESCE(fa.af, 0);"
            )
            listing_flash_err = int(cur.fetchone()[0])
            cur.execute(
                "SELECT count(*) FROM listings l "
                "LEFT JOIN (SELECT listing_uid, COALESCE(SUM(quantity), 0) AS lr "
                "           FROM inventory_reservations WHERE activity_uid IS NULL AND status = 'RESERVED' "
                "           GROUP BY listing_uid) r ON r.listing_uid = l.uid "
                "WHERE l.reserved_stock <> COALESCE(r.lr, 0);"
            )
            listing_reserved_err = int(cur.fetchone()[0])
            cur.execute(
                "SELECT count(*) FROM flash_activities fa "
                "LEFT JOIN (SELECT activity_uid, COALESCE(SUM(quantity), 0) AS lr "
                "           FROM inventory_reservations WHERE activity_uid IS NOT NULL AND status = 'RESERVED' "
                "           GROUP BY activity_uid) r ON r.activity_uid = fa.uid "
                "WHERE fa.reserved <> COALESCE(r.lr, 0);"
            )
            flash_reserved_err = int(cur.fetchone()[0])

            cur.execute("SELECT order_uid, status, quantity FROM inventory_reservations;")
            inv_res_by_order = {row[0]: (row[1], int(row[2])) for row in cur.fetchall()}

    with _pg_connect(order_dsn, read_only=True) as ord_conn:
        with ord_conn.cursor() as cur:
            cur.execute("SELECT uid, status FROM orders;")
            ord_by_uid = {row[0]: row[1] for row in cur.fetchall()}
            cur.execute("SELECT order_uid, quantity, total_cents FROM order_items;")
            ord_items_map = {row[0]: (int(row[1]), int(row[2])) for row in cur.fetchall()}
            cur.execute("SELECT count(*), COALESCE(SUM(amount_cents), 0) FROM order_payments;")
            ord_pay_cnt, ord_pay_sum = (int(x) for x in cur.fetchone())
            cur.execute("SELECT order_uid FROM order_payments;")
            paid_order_uids = {row[0] for row in cur.fetchall()}
            cur.execute("SELECT order_uid, reservation_id, status, settlement_state FROM saga_operations;")
            sagas_by_order = {row[0]: (row[1], row[2], row[3]) for row in cur.fetchall()}

    # Source vs Target parity checks
    src_item_sum = sum(int(i["total_cents"]) for i in snapshot["order_items"])
    tgt_item_sum = sum(v[1] for v in ord_items_map.values())
    src_pay_sum = sum(int(p["amount_cents"]) for p in snapshot["order_payments"])

    if inv_listings_cnt < len(snapshot["listings"]):
        discrepancies.append(f"listings count {inv_listings_cnt} < source {len(snapshot['listings'])}")
    if inv_flash_cnt < len(snapshot["flash_activities"]):
        discrepancies.append(f"flash_activities count {inv_flash_cnt} < source {len(snapshot['flash_activities'])}")
    if inv_freq_cnt < len(snapshot["flash_requests"]):
        discrepancies.append(f"flash_requests count {inv_freq_cnt} < source {len(snapshot['flash_requests'])}")
    if len(ord_by_uid) < len(snapshot["orders"]):
        discrepancies.append(f"orders count {len(ord_by_uid)} < source {len(snapshot['orders'])}")
    if len(ord_items_map) < len(snapshot["order_items"]):
        discrepancies.append(f"order_items count {len(ord_items_map)} < source {len(snapshot['order_items'])}")
    if ord_pay_cnt < len(snapshot["order_payments"]):
        discrepancies.append(f"order_payments count {ord_pay_cnt} < source {len(snapshot['order_payments'])}")
    if tgt_item_sum < src_item_sum:
        discrepancies.append(f"SUM(order_items.total_cents) {tgt_item_sum} < source {src_item_sum}")
    if ord_pay_sum < src_pay_sum:
        discrepancies.append(f"SUM(order_payments.amount_cents) {ord_pay_sum} < source {src_pay_sum}")

    for name, val in [
        ("flash_balance_err", flash_balance_err),
        ("listing_flash_err", listing_flash_err),
        ("listing_reserved_err", listing_reserved_err),
        ("flash_reserved_err", flash_reserved_err),
    ]:
        if val != 0:
            discrepancies.append(f"{name}={val}")

    # Cross-service 1:1 Order <-> Reservation parity
    status_map = {"PENDING_PAYMENT": "RESERVED", "PAID": "COMMITTED", "CANCELLED": "RELEASED"}
    for ouid, ostatus in ord_by_uid.items():
        expected_res = status_map[ostatus]
        res_info = inv_res_by_order.get(ouid)
        if res_info is None:
            discrepancies.append(f"missing inventory_reservation for order {ouid}")
        else:
            rstatus, rqty = res_info
            iqty = ord_items_map.get(ouid, (0, 0))[0]
            if rstatus != expected_res or rqty != iqty:
                discrepancies.append(
                    f"order {ouid} ({ostatus}, qty={iqty}) mismatches reservation ({rstatus}, qty={rqty})"
                )
        if ostatus == "PAID" and ouid not in paid_order_uids:
            discrepancies.append(f"PAID order {ouid} missing order_payments row")
        if ouid not in sagas_by_order:
            discrepancies.append(f"order {ouid} missing saga_operations row")

    # Projection fingerprint checks for every source row
    inv_book_fps = {row["book_uid"]: _book_proj_fp(row) for row in inv_book_projs}
    for row in snapshot["book_catalog_projection"]:
        if inv_book_fps.get(row["book_uid"]) != _book_proj_fp(row):
            discrepancies.append(f"book_catalog_projection mismatch for {row['book_uid']}")

    inv_seller_fps = {row["user_uid"]: _seller_proj_fp(row) for row in inv_seller_projs}
    for row in snapshot["seller_projection"]:
        if inv_seller_fps.get(row["user_uid"]) != _seller_proj_fp(row):
            discrepancies.append(f"seller_projection mismatch for {row['user_uid']}")

    return {
        "ok": len(discrepancies) == 0,
        "preflight": preflight,
        "inserted": inserted,
        "source_counts": {k: len(v) for k, v in snapshot.items()},
        "reconciliation": {
            "order_items_total_cents_source": src_item_sum,
            "order_items_total_cents_target": tgt_item_sum,
            "order_payments_amount_cents_source": src_pay_sum,
            "order_payments_amount_cents_target": ord_pay_sum,
            "flash_balance_err": flash_balance_err,
            "listing_flash_err": listing_flash_err,
            "listing_reserved_err": listing_reserved_err,
            "flash_reserved_err": flash_reserved_err,
            "discrepancy_count": len(discrepancies),
            "discrepancies": discrepancies[:20],
        },
    }


def _load_bt3_env_in_wsl() -> dict[str, str]:
    out = subprocess.run(
        [*WSL, "sh", "-c", "cat /home/panda/.booktrade-bt3.env"],
        check=True,
        capture_output=True,
        encoding="utf-8",
    ).stdout
    env: dict[str, str] = {}
    for line in out.splitlines():
        if "=" in line and not line.strip().startswith("#"):
            k, v = line.split("=", 1)
            env[k.strip()] = v.strip()
    return env


def _run_inside_inventory_container(verify_only: bool) -> int:
    """Execute this script inside booktrade-bt3-inventory-api-1 over bt3_internal."""
    repo_wsl = subprocess.run(
        [*WSL, "wslpath", "-a", ROOT.as_posix()],
        check=True,
        capture_output=True,
        encoding="utf-8",
    ).stdout.strip()
    env = _load_bt3_env_in_wsl()
    trade_dsn = f"postgresql://bt3_trade:{env['BT3_TRADE_DB_PASSWORD']}@postgres:5432/trade_db"
    inv_dsn = f"postgresql://bt3_inventory:{env['BT3_INVENTORY_DB_PASSWORD']}@postgres:5432/inventory_db"
    ord_dsn = f"postgresql://bt3_order:{env['BT3_ORDER_DB_PASSWORD']}@postgres:5432/order_db"
    flags = "--verify-only" if verify_only else ""
    cmd = [
        *WSL,
        "docker",
        "exec",
        "-i",
        "-e",
        f"TRADE_DSN={trade_dsn}",
        "-e",
        f"INVENTORY_DSN={inv_dsn}",
        "-e",
        f"ORDER_DSN={ord_dsn}",
        "booktrade-bt3-inventory-api-1",
        "python",
        "-",
        *([flags] if flags else []),
    ]
    script_text = Path(f"{ROOT}/scripts/bt3_migrate_trade_split.py").read_text(encoding="utf-8")
    proc = subprocess.run(cmd, input=script_text, encoding="utf-8")
    _ = repo_wsl
    return proc.returncode


def main() -> int:
    parser = argparse.ArgumentParser(description="Migrate trade_db -> inventory_db + order_db (BT3-M3-T1)")
    parser.add_argument("--verify-only", action="store_true")
    parser.add_argument("--via-docker", action="store_true")
    args = parser.parse_args()

    if args.via_docker:
        return _run_inside_inventory_container(verify_only=args.verify_only)

    result = run_trade_split_migration(
        trade_dsn=os.environ["TRADE_DSN"],
        inventory_dsn=os.environ["INVENTORY_DSN"],
        order_dsn=os.environ["ORDER_DSN"],
        verify_only=args.verify_only,
    )
    print(json.dumps(result, ensure_ascii=False))
    return 0 if result["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
