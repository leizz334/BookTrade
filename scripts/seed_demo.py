"""Idempotently seed the isolated BookTrade demo database with a realistic catalog."""

import argparse
import asyncio
import hashlib
import json
import os
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from uuid import UUID, uuid5
from urllib.parse import urlsplit

from sqlalchemy import select, text, tuple_
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.engine import URL, make_url
from src.auth.schemas import validate_password_length
from src.auth.utils import generate_passwd_hash
from src.config import Config
from src.db.main import async_engine
from src.db.models import (
    Book, BookFavorite, BookTag, FlashActivity, Listing, Order, OrderItem, OrderPayment, Review, Tag, User,
)

NAMESPACE = UUID("cdaaeaaa-ad3d-58b7-82c4-d6e025d5444b")
REFERENCE_TIME = datetime(2026, 11, 30, 12, 0, tzinfo=UTC)
CATALOG_PATH = Path(__file__).with_name("demo_data") / "catalog_verified.json"
TAG_LABELS = (
    "中文图书", "中国现当代文学", "外国文学", "古典文学", "科幻小说", "悬疑推理", "散文随笔",
    "历史", "中国史", "世界史", "传记回忆", "哲学", "社会学", "政治与法律", "计算机科学",
    "编程语言", "人工智能", "机器学习与数学", "经济管理", "商业与金融", "心理学", "教育学",
    "艺术与设计", "自然科学与科普", "生活旅行", "参考工具书",
)
REVIEW_NOTES = (
    "演示读后感：开篇交代得很清楚，人物和背景很快就立住了。",
    "演示读后感：有几段细节令人印象深刻，读完后还想再翻一遍。",
    "演示读后感：节奏舒展，适合留出一点完整时间慢慢阅读。",
    "演示读后感：结构清晰，读的时候顺手记下了几处值得回味的内容。",
    "演示读后感：文字有自己的气质，适合喜欢这个题材的读者。",
    "演示读后感：内容比预期丰富，读完之后对相关主题多了一些认识。",
    "演示读后感：章节短而完整，通勤途中也很方便继续阅读。",
    "演示读后感：叙述克制，没有急着给结论，留出了思考空间。",
    "演示读后感：有些章节尤其精彩，值得读者自己慢慢体会。",
    "演示读后感：这次先读一遍了解全貌，之后还会挑喜欢的章节重读。",
)


@dataclass
class Catalog:
    users: list[dict]
    books: list[dict]
    tags: list[dict]
    links: list[dict]
    listings: list[dict]
    reviews: list[dict]
    favorites: list[dict]
    orders: list[dict]
    order_items: list[dict]
    payments: list[dict]
    flash_activities: list[dict]


def demo_uid(name: str) -> UUID:
    return uuid5(NAMESPACE, name)


def demo_accounts() -> list[dict]:
    legacy = (
        ("btshop1", "shop1@demo.booktrade.example.com", "松林", "旧书店"),
        ("btshop2", "shop2@demo.booktrade.example.com", "纸舟", "读书社"),
        ("btshop3", "shop3@demo.booktrade.example.com", "青谷", "书房"),
        ("btbuyer", "buyer@demo.booktrade.example.com", "小舟", "读者"),
    )
    rows = [dict(uid=demo_uid(f"user:{i}"), username=row[0], email=row[1], first_name=row[2],
                 last_name=row[3], role="user", is_verified=True)
            for i, row in enumerate(legacy)]
    rows.extend(
        dict(uid=demo_uid(f"user:{i}"), username=f"bt_demo_{i + 1:02d}",
             email=f"reader{i + 1:02d}@demo.booktrade.example.com", first_name="演示读者",
             last_name=f"{i + 1:02d}", role="user", is_verified=True)
        for i in range(4, 50)
    )
    return rows


def verify_target(url: URL) -> None:
    address_overrides = {"host", "hostaddr", "port", "database", "dbname", "service", "dsn"}
    if (
        url.drivername != "postgresql+asyncpg"
        or url.database != "booktrade_demo"
        or url.username != "booktrade_demo"
        or url.host not in ("db", "localhost", "127.0.0.1", "::1")
        or address_overrides.intersection(url.query)
    ):
        raise ValueError("Demo seed requires the dedicated booktrade_demo database and booktrade_demo role.")


def valid_isbn(value: str) -> bool:
    isbn = value.replace("-", "").upper()
    if len(isbn) == 13 and isbn.isdigit():
        return sum(int(char) * (1 if index % 2 == 0 else 3) for index, char in enumerate(isbn)) % 10 == 0
    if len(isbn) == 10 and isbn[:9].isdigit() and (isbn[9].isdigit() or isbn[9] == "X"):
        return sum((10 - index) * (10 if char == "X" else int(char)) for index, char in enumerate(isbn)) % 11 == 0
    return False


def load_verified_books() -> list[dict]:
    try:
        payload = json.loads(CATALOG_PATH.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ValueError(f"Cannot load verified catalog snapshot at {CATALOG_PATH}.") from exc
    records = payload.get("records")
    if payload.get("source") != "Open Library Search API + Books API" or not isinstance(records, list):
        raise ValueError("Catalog snapshot is missing the expected public-source provenance.")
    if len(records) != 300:
        raise ValueError(f"Expected 300 verified book editions; found {len(records)}.")
    seen: set[str] = set()
    for row in records:
        isbn = row.get("isbn", "")
        if (
            not isinstance(isbn, str) or not isbn.startswith("9787") or not valid_isbn(isbn)
            or isbn in seen or not all(isinstance(row.get(field), str) and row[field].strip()
                                       for field in ("title", "author", "publisher", "published_date", "language"))
            or row.get("published_date_precision") not in {"day", "month", "year"}
            or (row.get("page_count") is not None and (not isinstance(row["page_count"], int)
                or isinstance(row["page_count"], bool) or row["page_count"] <= 0))
            or row.get("cover_url") is not None
        ):
            raise ValueError(f"Catalog snapshot contains incomplete, duplicated, or invalid ISBN data ({isbn!r}).")
        try:
            date.fromisoformat(row["published_date"])
        except ValueError as exc:
            raise ValueError(f"Invalid publication date for ISBN {isbn}.") from exc
        seen.add(isbn)
    return records


def primary_tag(title: str, author: str) -> str:
    value = f"{title} {author}".casefold()
    rules = (
        ("人工智能", ("人工智能", "机器学习", "深度学习", "大模型", "神经网络", "数据科学")),
        ("编程语言", ("python", "java", "c++", "编程", "程序设计", "网络爬虫", "语言程序")),
        ("计算机科学", ("计算机", "linux", "数据库", "软件", "算法", "网络技术", "信息技术")),
        ("经济管理", ("经济", "管理", "企业", "组织", "商业", "管理学")),
        ("商业与金融", ("金融", "投资", "股票", "市场", "资本", "财富")),
        ("中国史", ("中国史", "中国历史", "中国通史", "中国历代", "明史", "清史", "宋史", "唐史")),
        ("世界史", ("世界史", "世界历史", "全球史", "欧洲史", "美国史")),
        ("历史", ("历史", "史记", "朝代", "帝国", "文明", "战争", "考古")),
        ("哲学", ("哲学", "思想", "伦理", "逻辑", "周易", "论语", "道德经")),
        ("社会学", ("社会学", "社会调查", "人口", "城市", "社会问题")),
        ("政治与法律", ("法律", "政治", "宪法", "制度", "政策", "辩护", "规制")),
        ("心理学", ("心理", "认知", "情绪", "精神", "行为科学")),
        ("教育学", ("教育", "教学", "课堂", "学习方法", "教师")),
        ("艺术与设计", ("艺术", "设计", "绘画", "摄影", "音乐", "电影")),
        ("自然科学与科普", ("科学", "宇宙", "物理", "化学", "生物", "数学", "自然", "地球")),
        ("生活旅行", ("旅行", "旅游", "饮食", "生活", "健康", "园艺", "地图")),
        ("悬疑推理", ("推理", "悬疑", "谋杀", "侦探", "谜案")),
        ("科幻小说", ("科幻", "三体", "太空", "宇宙", "星球", "机器人")),
        ("传记回忆", ("传", "回忆录", "自传", "口述", "日记", "访谈")),
        ("古典文学", ("红楼梦", "三国演义", "西游记", "水浒", "古典", "唐诗", "宋词")),
        ("外国文学", ("外国文学", "[英]", "[美]", "[法]", "[日]", "海明威", "奥威尔", "福柯")),
        ("散文随笔", ("散文", "随笔", "书信", "札记", "杂文")),
    )
    for label, keywords in rules:
        if any(word in value for word in keywords):
            return label
    if any(word in value for word in ("小说", "故事", "文学", "文集", "全编", "作品")):
        return "中国现当代文学"
    if any(word in value for word in ("词典", "辞典", "手册", "教程", "指南", "教材", "工具书")):
        return "参考工具书"
    return "中文图书"


def build_catalog(records: list[dict] | None = None) -> Catalog:
    records = load_verified_books() if records is None else records
    users = demo_accounts()
    tags = [dict(uid=demo_uid(f"tag:{label}"), name=label) for label in TAG_LABELS]
    tag_by_name = {row["name"]: row["uid"] for row in tags}
    catalog = Catalog(users=users, books=[], tags=tags, links=[], listings=[], reviews=[],
                      favorites=[], orders=[], order_items=[], payments=[], flash_activities=[])
    seller_uids = [row["uid"] for row in users]
    book_uids: list[UUID] = []
    for index, source in enumerate(records):
        book_uid = demo_uid(f"book:isbn:{source['isbn']}")
        book_uids.append(book_uid)
        seller_uid = seller_uids[(index * 7) % len(seller_uids)]
        label = primary_tag(source["title"], source["author"])
        catalog.books.append(dict(
            uid=book_uid, title=source["title"], author=source["author"], publisher=source["publisher"],
            published_date=date.fromisoformat(source["published_date"]),
            published_date_precision=source["published_date_precision"], page_count=source["page_count"],
            language=source["language"], isbn=source["isbn"], description=source["description"],
            cover_url=source["cover_url"], user_uid=seller_uid,
        ))
        labels = {"中文图书", label}
        catalog.links.extend(dict(book_id=book_uid, tag_id=tag_by_name[name]) for name in sorted(labels))

    flash_listing_indexes = set(range(580, 590))
    for index, book_uid in enumerate(book_uids):
        base_price = 1_290 + (index * 479) % 6_200
        seller_index = (index * 7) % len(seller_uids)
        for offer in range(2):
            listing_index = index * 2 + offer
            seller_uid = seller_uids[seller_index if offer == 0 else (seller_index + 17) % len(seller_uids)]
            initial_stock = 3 + (listing_index * 7) % 8
            activity_quota = 2 if listing_index in flash_listing_indexes else 0
            paid_units = 1 if offer == 0 and index < 300 and index % 5 != 0 else 0
            created_at = REFERENCE_TIME - timedelta(days=(index + offer) % 45)
            catalog.listings.append(dict(
                uid=demo_uid(f"listing:{listing_index}"), book_uid=book_uid, seller_uid=seller_uid,
                price_cents=base_price + offer * (390 + index % 7 * 45),
                condition=("LIKE_NEW", "VERY_GOOD", "GOOD", "ACCEPTABLE")[listing_index % 4],
                stock=initial_stock - activity_quota - paid_units, reserved_stock=0, flash_stock=activity_quota,
                status="ACTIVE", created_at=created_at, update_at=created_at,
            ))

    for index in range(500):
        book_index = (index * 73) % len(book_uids)
        user_index = (index * 7 + 11 + index // len(book_uids)) % len(users)
        created_at = REFERENCE_TIME - timedelta(days=index % 120, hours=index % 12)
        catalog.favorites.append(dict(
            user_uid=users[user_index]["uid"], book_uid=book_uids[book_index], created_at=created_at,
        ))
        review_book_index = (index * 97 + 19) % len(book_uids)
        review_user_index = (index * 13 + 3) % len(users)
        review_date = (REFERENCE_TIME - timedelta(days=index % 150, hours=index % 24)).replace(tzinfo=None)
        catalog.reviews.append(dict(
            uid=demo_uid(f"review:{index}"), book_uid=book_uids[review_book_index],
            user_uid=users[review_user_index]["uid"], rating=(5, 4, 5, 3, 4)[index % 5],
            review_text=REVIEW_NOTES[(index * 11 + 2) % len(REVIEW_NOTES)],
            created_at=review_date, update_at=review_date,
        ))

    # One historical outcome per first-offer listing; paid inventory was deducted above.
    for index in range(300):
        listing = catalog.listings[index * 2]
        book = catalog.books[index]
        buyer_uid = users[(index * 7 + 1) % len(users)]["uid"]
        order_uid = demo_uid(f"order:{index}")
        created_at = REFERENCE_TIME - timedelta(days=1 + index % 120, hours=index % 24)
        paid = index % 5 != 0
        price = listing["price_cents"]
        catalog.orders.append(dict(
            uid=order_uid, buyer_uid=buyer_uid, idempotency_key=f"demo-order-{index + 1:04d}",
            flash_activity_uid=None,
            request_hash=hashlib.sha256(f"{listing['uid']}:1".encode("ascii")).hexdigest(),
            status="PAID" if paid else "CANCELLED", created_at=created_at,
            update_at=created_at + (timedelta(minutes=2) if paid else timedelta(minutes=18)),
            expires_at=created_at + timedelta(minutes=20),
        ))
        catalog.order_items.append(dict(
            order_uid=order_uid, listing_uid=listing["uid"], book_uid=book["uid"], seller_uid=listing["seller_uid"],
            book_title=book["title"], unit_price_cents=price, quantity=1, total_cents=price,
        ))
        if paid:
            catalog.payments.append(dict(
                txn_id=f"demo-payment-{index + 1:04d}", order_uid=order_uid, amount_cents=price,
                paid_at=created_at + timedelta(minutes=2),
            ))

    for index, listing_index in enumerate(sorted(flash_listing_indexes)):
        listing = catalog.listings[listing_index]
        starts_at = REFERENCE_TIME + timedelta(days=7 + index * 3)
        catalog.flash_activities.append(dict(
            uid=demo_uid(f"flash-activity:{index}"), listing_uid=listing["uid"], status="READY", generation=1,
            admission_mode="REDIS", price_cents=max(100, listing["price_cents"] * 8 // 10),
            quota=2, available=2, reserved=0, sold=0, returned=0,
            starts_at=starts_at, ends_at=starts_at + timedelta(days=2),
        ))

    if len(set((row["seller_uid"], row["book_uid"]) for row in catalog.listings)) != len(catalog.listings):
        raise ValueError("Demo listings contain duplicate active seller/book pairs.")
    if any(row["stock"] < 0 or row["reserved_stock"] < 0 or row["flash_stock"] < 0
           for row in catalog.listings):
        raise ValueError("Demo listing inventory cannot be negative.")
    return catalog


def matching_rows(table, rows):
    if not rows:
        return text("false")
    keys = tuple(table.primary_key.columns)
    return tuple_(*keys).in_([tuple(row[column.name] for column in keys) for row in rows])


async def insert_missing(conn, table, rows) -> int:
    if not rows:
        return 0
    statement = insert(table).values(rows).on_conflict_do_nothing(index_elements=list(table.primary_key.columns))
    result = await conn.execute(statement.returning(*table.primary_key.columns))
    return len(result.all())


async def ensure_accounts(conn, accounts):
    expected = {row["uid"]: (row["email"], row["username"], row["role"]) for row in accounts}
    users = User.__table__
    rows = (await conn.execute(
        select(users.c.uid, users.c.email, users.c.username, users.c.role).where(users.c.uid.in_(expected))
    )).all()
    if any(tuple(row[1:]) != expected[row[0]] for row in rows):
        raise ValueError("Existing identities at the fixed demo IDs do not match this seed.")
    found = {row[0] for row in rows}
    missing = [row for row in accounts if row["uid"] not in found]
    if not missing:
        return 0
    password = os.environ.get("BOOKTRADE_DEMO_PASSWORD", "")
    if len(password) < 12:
        raise ValueError("Set BOOKTRADE_DEMO_PASSWORD in the local demo environment for new demo accounts.")
    password_hash = generate_passwd_hash(validate_password_length(password))
    return await insert_missing(conn, users, [dict(row, password_hash=password_hash) for row in missing])


def seed_counts(catalog: Catalog):
    return (
        (User.__table__, catalog.users), (Book.__table__, catalog.books), (Tag.__table__, catalog.tags),
        (BookTag.__table__, catalog.links), (Listing.__table__, catalog.listings),
        (Review.__table__, catalog.reviews), (BookFavorite.__table__, catalog.favorites),
        (Order.__table__, catalog.orders), (OrderItem.__table__, catalog.order_items),
        (OrderPayment.__table__, catalog.payments), (FlashActivity.__table__, catalog.flash_activities),
    )


def verify_demo_redis(url: str, prefix: str) -> None:
    address = urlsplit(url)
    if (prefix != "booktrade:demo:" or address.scheme != "redis"
            or address.hostname not in {"redis-cache", "localhost", "127.0.0.1", "::1"}
            or address.path != "/0" or address.query or address.fragment):
        raise ValueError("Demo rankings require the dedicated booktrade:demo: cache namespace in Redis DB 0.")


def ranking_scores(catalog: Catalog, window: str) -> dict[str, int]:
    if window not in {"day", "week"}:
        raise ValueError("Unsupported ranking window")
    # Deliberately synthetic demo heat, not real readership or sales statistics.
    base, step = (350, 7) if window == "day" else (1950, 31)
    return {str(book["uid"]): base - index * step for index, book in enumerate(catalog.books[:40])}


async def seed_rankings(catalog: Catalog, apply: bool, now: datetime) -> dict:
    from src.books.cache import book_detail_cache
    from src.books.ranking import bounds, ranking_key

    verify_demo_redis(Config.cache_redis_url, Config.REDIS_KEY_PREFIX)
    client = book_detail_cache.redis
    summary = {}
    try:
        for window in ("day", "week"):
            key = ranking_key(window, now)
            inserted = 0
            if apply:
                # NX preserves both prior seed values and real browsing increments.
                # Expiry is established only for a new key, never extended on replay.
                async with client.pipeline(transaction=True) as pipe:
                    pipe.zadd(key, ranking_scores(catalog, window), nx=True)
                    pipe.expireat(key, bounds(window, now)[1] + timedelta(days=2), nx=True)
                    inserted, _ = await pipe.execute()
            members = await client.zrange(key, 0, -1, withscores=True)
            scores = [(uid.decode("ascii"), score) for uid, score in members]
            summary[window] = {"inserted": inserted, "members": len(members),
                               "scores_sha256": hashlib.sha256(json.dumps(scores).encode()).hexdigest(),
                               "ttl_seconds": await client.ttl(key), "expires_at": await client.expiretime(key)}
    finally:
        await client.aclose()
    return summary


async def audit_catalog(conn, catalog: Catalog) -> dict:
    """Read-only relational/inventory checks; never repair or rewrite existing rows."""
    checks = {
        "negative_inventory": "SELECT count(*) FROM listings WHERE stock<0 OR reserved_stock<0 OR flash_stock<0",
        "order_item_mismatch": """
            SELECT count(*) FROM order_items i
              JOIN orders o ON o.uid=i.order_uid JOIN listings l ON l.uid=i.listing_uid
             WHERE i.book_uid<>l.book_uid OR i.seller_uid<>l.seller_uid OR o.buyer_uid=i.seller_uid
                OR i.total_cents<>CAST(i.unit_price_cents AS bigint)*i.quantity OR i.quantity<=0
        """,
        "payment_mismatch": """
            SELECT count(*) FROM orders o LEFT JOIN order_items i ON i.order_uid=o.uid
              LEFT JOIN order_payments p ON p.order_uid=o.uid
             WHERE i.order_uid IS NULL OR (o.status='PAID' AND
                   (p.order_uid IS NULL OR p.amount_cents<>i.total_cents))
                OR (o.status<>'PAID' AND p.order_uid IS NOT NULL)
        """,
        "normal_reservation_mismatch": """
            SELECT count(*) FROM listings l WHERE l.reserved_stock <>
              (SELECT coalesce(sum(i.quantity),0) FROM orders o JOIN order_items i ON i.order_uid=o.uid
                WHERE i.listing_uid=l.uid AND o.status='PENDING_PAYMENT' AND o.flash_activity_uid IS NULL)
        """,
        "flash_inventory_mismatch": """
            SELECT count(*) FROM listings l WHERE l.flash_stock <>
              (SELECT coalesce(sum(CAST(a.available AS bigint)+a.reserved),0)
                 FROM flash_activities a WHERE a.listing_uid=l.uid)
        """,
        "flash_quota_mismatch": """
            SELECT count(*) FROM flash_activities a
             WHERE a.quota<>CAST(a.available AS bigint)+a.reserved+a.sold+a.returned
                OR a.reserved<>(SELECT count(*) FROM orders o WHERE o.flash_activity_uid=a.uid AND o.status='PENDING_PAYMENT')
                OR a.sold<>(SELECT count(*) FROM orders o WHERE o.flash_activity_uid=a.uid AND o.status='PAID')
        """,
        "orphaned_relations": """
            SELECT (SELECT count(*) FROM books b LEFT JOIN users u ON u.uid=b.user_uid WHERE b.user_uid IS NOT NULL AND u.uid IS NULL)
             +(SELECT count(*) FROM booktag bt LEFT JOIN books b ON b.uid=bt.book_id LEFT JOIN tags t ON t.uid=bt.tag_id WHERE b.uid IS NULL OR t.uid IS NULL)
             +(SELECT count(*) FROM reviews r LEFT JOIN books b ON b.uid=r.book_uid LEFT JOIN users u ON u.uid=r.user_uid WHERE b.uid IS NULL OR u.uid IS NULL)
             +(SELECT count(*) FROM book_favorites f LEFT JOIN books b ON b.uid=f.book_uid LEFT JOIN users u ON u.uid=f.user_uid WHERE b.uid IS NULL OR u.uid IS NULL)
        """,
    }
    differences = {name: await conn.scalar(text(sql)) for name, sql in checks.items()}
    if any(differences.values()):
        raise ValueError(f"Demo consistency check failed (nothing repaired): {differences}")
    # A baseline delta is reported, not 'fixed': operators may legitimately restock.
    listing = Listing.__table__
    rows = (await conn.execute(select(listing).where(matching_rows(listing, catalog.listings)))).mappings().all()
    inventory = sum(row["stock"] + row["reserved_stock"] + row["flash_stock"] for row in rows)
    paid_units = await conn.scalar(text("""
        SELECT coalesce(sum(i.quantity),0) FROM order_items i JOIN orders o ON o.uid=i.order_uid
         WHERE o.status='PAID' AND i.listing_uid=ANY(CAST(:uids AS uuid[]))
    """), {"uids": [row["uid"] for row in catalog.listings]})
    initial_units = sum(3 + (index * 7) % 8 for index in range(len(catalog.listings)))
    return {"violations": differences, "initial_inventory_units": initial_units,
            "current_inventory_units": inventory, "paid_units": paid_units,
            "baseline_inventory_delta": inventory + paid_units - initial_units}


async def database_fingerprints(conn, catalog: Catalog) -> dict[str, str]:
    """Hash every seeded column, including timestamps; no private values are printed."""
    result = {}
    for table, rows in seed_counts(catalog):
        actual = (await conn.execute(select(table).where(matching_rows(table, rows))
                                     .order_by(*table.primary_key.columns))).mappings().all()
        payload = json.dumps([dict(row) for row in actual], sort_keys=True, default=str).encode()
        result[table.name] = hashlib.sha256(payload).hexdigest()
    return result


async def run(apply: bool):
    verify_target(make_url(Config.DATABASE_URL))
    verify_demo_redis(Config.cache_redis_url, Config.REDIS_KEY_PREFIX)
    catalog = build_catalog()
    inserted = {}
    try:
        async with async_engine.begin() as conn:
            identity = (await conn.execute(text(
                "SELECT current_database(), current_user, r.rolsuper "
                "FROM pg_roles AS r WHERE r.rolname = current_user"
            ))).one()
            if identity != ("booktrade_demo", "booktrade_demo", False):
                raise ValueError("Refusing to seed unless connected as the non-superuser booktrade_demo role.")
            if await conn.scalar(text("SELECT version_num FROM alembic_version")) != "f620a0010007":
                raise ValueError("Run the latest Alembic migrations on booktrade_demo before seeding.")
            if apply:
                await conn.execute(text("SELECT pg_advisory_xact_lock(872004210191)"))
                inserted["users"] = await ensure_accounts(conn, catalog.users)
                for table, rows in seed_counts(catalog)[1:]:
                    inserted[table.name] = await insert_missing(conn, table, rows)
            counts = {}
            for table, rows in seed_counts(catalog):
                counts[table.name] = await conn.scalar(
                    select(text("count(*)")).select_from(table).where(matching_rows(table, rows))
                )
                if counts[table.name] != len(rows):
                    raise ValueError(f"Missing seed rows in {table.name}; use --apply to insert missing data.")
            consistency = await audit_catalog(conn, catalog)
            fingerprints = await database_fingerprints(conn, catalog)
            states = dict((await conn.execute(text("SELECT status,count(*) FROM orders GROUP BY status"))).all())
        # PG is committed first. Redis can be rebuilt safely by a later replay.
        rankings = await seed_rankings(catalog, apply, datetime.now(UTC))
        summary = {"database": "booktrade_demo", "inserted": inserted, "counts": counts,
                   "order_states": states, "consistency": consistency, "rankings": rankings,
                   "fingerprints": fingerprints, "synthetic_engagement": True}
        print(json.dumps(summary, ensure_ascii=False, sort_keys=True))
        return summary
    finally:
        await async_engine.dispose()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--apply", action="store_true", help="Insert missing demo records")
    mode.add_argument("--check", action="store_true", help="Count the stable demo records")
    args = parser.parse_args()
    try:
        asyncio.run(run(args.apply))
    except ValueError as exc:
        parser.exit(2, str(exc) + "\n")


if __name__ == "__main__":
    main()
