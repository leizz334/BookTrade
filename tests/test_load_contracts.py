import pytest


def test_load_classification_counts_only_expected_status_and_error():
    from benchmarks.load_contracts import request_result

    assert request_result("place", 201, None) == "place 201"
    assert request_result("place", 409, "insufficient_stock") == "place 409"
    assert request_result("login", 429, "auth_rate_limited") == "login 429"
    assert request_result("cancel", 200, None) == "cancel 200"
    for call in (
        ("place", 409, "idempotency_conflict"), ("place", 503, "authentication_unavailable"),
        ("login", 429, None), ("catalog", 429, "auth_rate_limited"),
    ):
        assert request_result(*call) is None


def test_load_inventory_detects_bad_reservation_and_overstock():
    from benchmarks.load_contracts import check_inventory

    result = check_inventory(10, 7, 2, [("PENDING_PAYMENT", 2), ("PAID", 1), ("CANCELLED", 5)])
    assert result == {"available": 7, "reserved": 2, "pending_orders": 1, "paid_units": 1, "cancelled_orders": 1}
    with pytest.raises(ValueError, match="reservation"):
        check_inventory(10, 8, 2, [("PENDING_PAYMENT", 1)])
    with pytest.raises(ValueError, match="conservation"):
        check_inventory(10, 10, 1, [("PENDING_PAYMENT", 1)])


def test_load_seed_rejects_non_test_target_and_non_loopback_servers():
    from benchmarks.load_contracts import isolated_endpoints, verify_host

    isolated_endpoints(
        "postgresql+asyncpg://booktrade_test@127.0.0.1:15432/booktrade_test",
        "redis://127.0.0.1:16379/15", "booktrade:test:",
    )
    with pytest.raises(ValueError, match="isolated"):
        isolated_endpoints(
            "postgresql+asyncpg://booktrade_test@127.0.0.1:15432/booktrade",
            "redis://127.0.0.1:16379/15", "booktrade:test:",
        )
    verify_host("http://127.0.0.1:18200")
    with pytest.raises(ValueError, match="loopback"):
        verify_host("http://example.org:8000")
