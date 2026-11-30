from collections import Counter
from dataclasses import asdict

import pytest
from sqlalchemy import text
from sqlalchemy.engine import make_url

from scripts.seed_demo import (
    audit_catalog, build_catalog, database_fingerprints, ensure_accounts, insert_missing,
    load_verified_books, ranking_scores, seed_counts, valid_isbn, verify_demo_redis, verify_target,
)
from src.db.main import async_engine
from src.orders.schemas import OrderCreateModel
from src.orders.service import request_fingerprint


@pytest.mark.parametrize("database", ["booktrade", "booktrade_test", "adaptive_rag", "postgres"])
def test_demo_seed_rejects_other_databases(database):
    with pytest.raises(ValueError, match="booktrade"):
        verify_target(make_url(f"postgresql+asyncpg://booktrade_demo@localhost/{database}"))


@pytest.mark.parametrize("query", ["host", "hostaddr", "port", "database", "dbname", "service", "dsn"])
def test_demo_seed_rejects_query_parameter_address_overrides(query):
    with pytest.raises(ValueError, match="booktrade"):
        verify_target(make_url(f"postgresql+asyncpg://booktrade_demo@localhost/booktrade_demo?{query}=outside"))


def test_demo_seed_requires_exact_non_superuser_identity():
    verify_target(make_url("postgresql+asyncpg://booktrade_demo@db/booktrade_demo"))
    for address in ("postgresql+asyncpg://postgres@db/booktrade_demo",
                    "postgresql+asyncpg://booktrade_demo@other/booktrade_demo",
                    "postgresql://booktrade_demo@db/booktrade_demo"):
        with pytest.raises(ValueError):
            verify_target(make_url(address))


@pytest.mark.parametrize("url,prefix", [
    ("redis://redis-cache:6379/15", "booktrade:demo:"),
    ("redis://outside:6379/0", "booktrade:demo:"),
    ("redis://redis-cache:6379/0", "booktrade:test:"),
    ("redis://redis-cache:6379/0?db=15", "booktrade:demo:"),
])
def test_demo_rankings_reject_other_namespaces(url, prefix):
    with pytest.raises(ValueError):
        verify_demo_redis(url, prefix)


def test_verified_snapshot_retains_unknown_facts_and_provenance():
    records = load_verified_books()
    assert len({row["isbn"] for row in records}) == len(records) == 300
    assert all(valid_isbn(row["isbn"]) for row in records)
    assert sum(row["page_count"] is None for row in records) == 211
    assert Counter(row["published_date_precision"] for row in records) == {"day": 224, "month": 29, "year": 47}
    assert all(row["cover_url"] is None and row["source_url"].endswith(row["isbn"]) for row in records)
    assert all("�" not in row["title"] for row in records)


def test_catalog_is_stable_complete_and_covers_multiple_sellers():
    first = build_catalog()
    assert first == build_catalog()
    assert {name: len(rows) for name, rows in asdict(first).items()} == {
        "users": 50, "books": 300, "tags": 26, "links": len(first.links), "listings": 600,
        "reviews": 500, "favorites": 500, "orders": 300, "order_items": 300,
        "payments": 240, "flash_activities": 10,
    }
    assert len({row["uid"] for row in first.listings}) == 600
    assert len({(row["user_uid"], row["book_uid"]) for row in first.favorites}) == 500
    sellers = {}
    for listing in first.listings:
        sellers.setdefault(listing["book_uid"], set()).add(listing["seller_uid"])
    assert len(sellers) == 300 and all(len(uids) == 2 for uids in sellers.values())
    assert Counter(row["status"] for row in first.orders) == {"PAID": 240, "CANCELLED": 60}
    assert all(row["review_text"].startswith("演示读后感：") for row in first.reviews)
    for window in ("day", "week"):
        scores = ranking_scores(first, window)
        assert len(scores) == 40 and min(scores.values()) > 0


def test_seed_inventory_payments_and_fingerprints_match_real_business_rules():
    catalog = build_catalog()
    items = {row["order_uid"]: row for row in catalog.order_items}
    payments = {row["order_uid"]: row for row in catalog.payments}
    users = {row["uid"] for row in catalog.users}
    for order in catalog.orders:
        item = items[order["uid"]]
        assert order["buyer_uid"] in users and order["buyer_uid"] != item["seller_uid"]
        assert order["request_hash"] == request_fingerprint(OrderCreateModel(
            listing_uid=item["listing_uid"], quantity=item["quantity"],
        ))
        assert (order["uid"] in payments) == (order["status"] == "PAID")
        if order["status"] == "PAID":
            assert payments[order["uid"]]["amount_cents"] == item["total_cents"]
    paid = sum(items[row["uid"]]["quantity"] for row in catalog.orders if row["status"] == "PAID")
    assert sum(row["stock"]+row["reserved_stock"]+row["flash_stock"] for row in catalog.listings)+paid == 3900
    assert sum(row["flash_stock"] for row in catalog.listings) == 20
    assert all(row["quota"] == row["available"]+row["reserved"]+row["sold"]+row["returned"]
               for row in catalog.flash_activities)


def test_seed_insert_replay_preserves_operator_changes_on_real_pg(run_api, monkeypatch):
    # Exercise helpers in a rolled-back transaction on the physically isolated
    # test PostgreSQL. The seed CLI itself must still refuse booktrade_test.
    monkeypatch.setenv("BOOKTRADE_DEMO_PASSWORD", "synthetic-demo-test-password")

    async def scenario(_client):
        catalog = build_catalog()
        async with async_engine.connect() as conn:
            transaction = await conn.begin()
            try:
                assert await ensure_accounts(conn, catalog.users) == 50
                for table, rows in seed_counts(catalog)[1:]:
                    assert await insert_missing(conn, table, rows) == len(rows)
                assert (await audit_catalog(conn, catalog))["baseline_inventory_delta"] == 0
                baseline = await database_fingerprints(conn, catalog)
                assert await ensure_accounts(conn, catalog.users) == 0
                for table, rows in seed_counts(catalog)[1:]:
                    assert await insert_missing(conn, table, rows) == 0
                assert await database_fingerprints(conn, catalog) == baseline
                await conn.execute(text("UPDATE books SET description='operator change' WHERE uid=:uid"),
                                   {"uid": catalog.books[0]["uid"]})
                await conn.execute(text("UPDATE listings SET price_cents=price_cents+100 WHERE uid=:uid"),
                                   {"uid": catalog.listings[0]["uid"]})
                changed = await database_fingerprints(conn, catalog)
                assert changed != baseline
                for table, rows in seed_counts(catalog)[1:]:
                    assert await insert_missing(conn, table, rows) == 0
                assert await database_fingerprints(conn, catalog) == changed
                assert (await audit_catalog(conn, catalog))["baseline_inventory_delta"] == 0
            finally:
                await transaction.rollback()

    run_api(scenario)
