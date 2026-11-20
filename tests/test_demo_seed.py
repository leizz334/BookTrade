from sqlalchemy.engine import make_url
import pytest

from scripts.seed_demo import build_catalog, verify_target


@pytest.mark.parametrize("database", ["booktrade_test", "adaptive_rag", "postgres"])
def test_demo_seed_rejects_other_databases(database):
    with pytest.raises(ValueError, match="booktrade"):
        verify_target(make_url(f"postgresql+asyncpg://localhost/{database}"))


def test_demo_seed_rejects_query_parameter_address_overrides():
    with pytest.raises(ValueError, match="booktrade"):
        verify_target(make_url("postgresql+asyncpg://localhost/booktrade?host=outside.example.com"))


def test_catalog_is_stable_and_covers_inventory_and_multiple_sellers():
    first = build_catalog()
    second = build_catalog()
    assert first == second
    assert len(first.books) == 24
    assert len(first.listings) == 36
    assert len({row["uid"] for row in first.listings}) == 36
    assert {row["status"] for row in first.listings} == {"ACTIVE", "INACTIVE"}
    assert any(row["stock"] == 0 for row in first.listings)
    distinct_sellers = {}
    for listing in first.listings:
        distinct_sellers.setdefault(listing["book_uid"], set()).add(listing["seller_uid"])
    assert sum(len(sellers) > 1 for sellers in distinct_sellers.values()) == 12
    assert len(first.tags) == 6
    assert len(first.reviews) >= 12
