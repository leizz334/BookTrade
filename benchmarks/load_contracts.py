"""Safety and accounting shared by the load runner and its tests."""

from urllib.parse import urlsplit

from sqlalchemy.engine import make_url


EXPECTED = {
    "catalog": {200: None},
    "detail-hot": {200: None},
    "detail-cold": {200: None},
    "detail-bypass": {200: None},
    "detail-race": {200: None, 503: "book_detail_unavailable"},
    "detail-no-lock": {200: None, 503: "book_detail_unavailable"},
    "detail-fault-bound": {200: None, 503: "book_detail_unavailable"},
    "detail-fault-unbound": {200: None, 503: "database_busy"},
    "listing": {200: None},
    "market": {200: None},
    "me": {200: None},
    "order-create": {201: None, 202: None},
    "order-pay": {200: None},
    "fault-books": {200: None, 502: None, 503: "book_detail_unavailable"},
    "fault-orders-me": {200: None, 502: None, 503: None},
    "login": {200: None, 429: "auth_rate_limited"},
    "place": {201: None, 409: "insufficient_stock"},
    "duplicate": {201: None, 200: None},
    "cancel": {200: None},
}


def request_result(operation, status, error_code):
    outcomes = EXPECTED[operation]
    if status in outcomes and outcomes[status] == error_code:
        return f"{operation} {status}"
    return None


def check_inventory(initial, available, reserved, orders):
    pending = [qty for status, qty in orders if status == "PENDING_PAYMENT"]
    paid = sum(qty for status, qty in orders if status == "PAID")
    if min(available, reserved) < 0 or reserved != sum(pending):
        raise ValueError("stock reservation invariant failed")
    if available + reserved + paid != initial:
        raise ValueError("inventory conservation failed")
    if any(status not in {"PENDING_PAYMENT", "PAID", "CANCELLED"} or qty <= 0 for status, qty in orders):
        raise ValueError("invalid order state or quantity")
    return {
        "available": available, "reserved": reserved, "pending_orders": len(pending), "paid_units": paid,
        "cancelled_orders": sum(status == "CANCELLED" for status, _ in orders),
    }


def isolated_endpoints(database_url, redis_url, prefix):
    database = make_url(database_url)
    redis = urlsplit(redis_url)
    if (
        (database.host, database.port, database.database, database.username)
        != ("127.0.0.1", 15432, "booktrade_test", "booktrade_test")
        or (redis.hostname, redis.port, redis.path) != ("127.0.0.1", 16379, "/15")
        or prefix != "booktrade:test:"
    ):
        raise ValueError("load test requires isolated booktrade_test PostgreSQL and Redis database 15")


def verify_host(host):
    parsed = urlsplit(host)
    if (
        parsed.scheme != "http" or parsed.hostname != "127.0.0.1" or parsed.port is None
        or parsed.username or parsed.password or parsed.query or parsed.fragment or parsed.path
    ):
        raise ValueError("load tests require an explicit loopback HTTP host and port")
