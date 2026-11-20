"""Insert stable BookTrade demo rows in the local development database."""

import argparse
import asyncio
import os
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from uuid import UUID, uuid5

from sqlalchemy import select, text, tuple_
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.engine import URL, make_url

from src.auth.schemas import validate_password_length
from src.auth.utils import generate_passwd_hash
from src.config import Config
from src.db.main import async_engine
from src.db.models import Book, BookTag, Listing, Review, Tag, User

NAMESPACE = UUID("cdaaeaaa-ad3d-58b7-82c4-d6e025d5444b")
TAGS = ("城市漫游", "自然手记", "设计与艺术", "日常生活", "文学随笔", "思考与技术")
BOOKS = (
    ("从一座小城出发", "梁闻溪", "远山书社", 0),
    ("咖啡馆里的城市地图", "周然", "青石出版", 0),
    ("山海之间的步行日记", "许听澜", "远山书社", 0),
    ("漫游者的书房", "顾南风", "页间书局", 0),
    ("植物的日常", "陈野", "山野读物", 1),
    ("给夜行鸟的信", "沈春岫", "纸间出版", 1),
    ("阳台上的四季", "郭弦", "山野读物", 1),
    ("在溪流边练习观察", "程闻溪", "青藤出版社", 1),
    ("设计的温度", "周知远", "城市文化出版社", 2),
    ("字里行间的形状", "何定秋", "画布出版", 2),
    ("日常配色课", "钱青枝", "画布出版", 2),
    ("图像之外的世界", "孟千木", "页间书局", 2),
    ("晚饭之后", "李舟", "三月书局", 3),
    ("有窗户的厨房", "范雨庭", "三月书局", 3),
    ("一平方的花园", "赵诗言", "青藤出版社", 3),
    ("把日子过成诗", "沈云间", "三月书局", 3),
    ("把日常写成信", "纪芷", "纸间出版", 4),
    ("湖边的六月", "卫舟行", "远山书社", 4),
    ("温柔的空白页", "吴晴", "页间书局", 4),
    ("给书店的一封信", "陆晓川", "青石出版", 4),
    ("The Slow Desk", "Mina Ford", "Page & Pine", 5),
    ("数据里的一天", "何仲宁", "城市文化出版社", 5),
    ("森林里的算法", "王离", "山野读物", 5),
    ("城市里的植物笔记", "许静川", "青藤出版社", 1),
)
NOTES = (
    "适合周末慢慢翻。作者用许多具体的场景串起看似平常的日子，读完会想再走一遍熟悉的路。",
    "书里有几段读起来很有画面。我最喜欢章节末的小结，适合在读完后做一点自己的记录。",
    "编排清楚，短小的篇幅适合通勤阅读。从第二章开始，例子比开头的介绍具体很多。",
    "这本书值得留在手边。第一次阅读了解全貌，再翻时还能在一些段落里找到新的细节。",
)


@dataclass
class Catalog:
    books: list[dict]
    tags: list[dict]
    links: list[dict]
    reviews: list[dict]
    listings: list[dict]


def demo_uid(name: str) -> UUID:
    return uuid5(NAMESPACE, name)


def demo_accounts() -> list[dict]:
    return [
        dict(uid=demo_uid(username), username=username, email=email,
             first_name=name, last_name=name_end, role="user", is_verified=True)
        for username, email, name, name_end in (
            ("btshop1", "shop1@demo.booktrade.example.com", "松林", "旧书店"),
            ("btshop2", "shop2@demo.booktrade.example.com", "纸舟", "读书社"),
            ("btshop3", "shop3@demo.booktrade.example.com", "青谷", "书房"),
            ("btbuyer", "buyer@demo.booktrade.example.com", "小舟", "读者"),
        )
    ]


def verify_target(url: URL) -> None:
    address_overrides = {"host", "hostaddr", "port", "database", "dbname", "service", "dsn"}
    if (url.drivername != "postgresql+asyncpg" or url.database != "booktrade"
            or url.host not in ("localhost", "127.0.0.1", "::1")
            or address_overrides.intersection(url.query)):
        raise ValueError("Demo seed requires the local booktrade development database with an explicit local address.")


def build_catalog() -> Catalog:
    tags = [dict(uid=demo_uid(f"tag:{i}"), name=label) for i, label in enumerate(TAGS)]
    catalog = Catalog(books=[], tags=tags, links=[], reviews=[], listings=[])
    for i, (title, author, publisher, tag) in enumerate(BOOKS):
        book = demo_uid(f"book:{i}")
        seller = demo_uid(f"btshop{i % 3 + 1}")
        catalog.books.append(dict(
            uid=book, title=title, author=author, publisher=publisher,
            published_date=date(2020 + i % 6, i % 12 + 1, i % 21 + 1),
            language="en" if i == 20 else "zh", page_count=156 + (i * 17) % 220, user_uid=seller,
        ))
        catalog.links.append(dict(book_id=book, tag_id=catalog.tags[tag]["uid"]))
        if i % 3 == 0:
            catalog.links.append(dict(book_id=book, tag_id=catalog.tags[(tag + 2) % len(TAGS)]["uid"]))
        if i % 4 != 2:
            catalog.reviews.append(dict(
                uid=demo_uid(f"review:{i}"), book_uid=book, user_uid=demo_uid("btbuyer"),
                rating=(5, 4, 5, 3)[i % 4], review_text=NOTES[(i // 2) % len(NOTES)],
            ))
        price = 1680 + (i * 310) % 4970
        catalog.listings.append(dict(
            uid=demo_uid(f"listing:{i}:0"), book_uid=book, seller_uid=seller,
            price_cents=price, stock=(0, 3, 2, 9, 1, 6, 12)[i % 7],
            status="INACTIVE" if i in (7, 15, 21) else "ACTIVE",
        ))
        if i % 2 == 0:
            catalog.listings.append(dict(
                uid=demo_uid(f"listing:{i}:1"), book_uid=book, seller_uid=demo_uid(f"btshop{(i + 1) % 3 + 1}"),
                price_cents=price + 520, stock=(i % 5) + 1,
                status="INACTIVE" if i == 18 else "ACTIVE",
            ))
    return catalog


def matching_rows(table, rows):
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
        raise ValueError("Set BOOKTRADE_DEMO_PASSWORD locally (at least 12 characters) for new demo accounts.")
    password_hash = generate_passwd_hash(validate_password_length(password))
    return await insert_missing(conn, users, [dict(row, password_hash=password_hash) for row in missing])


async def run(apply: bool):
    verify_target(make_url(Config.DATABASE_URL))
    catalog = build_catalog()
    accounts = demo_accounts()
    now = datetime.now(timezone.utc)
    for age, row in enumerate(reversed(catalog.listings)):
        row["created_at"] = row["update_at"] = now - timedelta(seconds=age)
    sections = (
        (Book.__table__, catalog.books), (Tag.__table__, catalog.tags),
        (BookTag.__table__, catalog.links), (Review.__table__, catalog.reviews),
        (Listing.__table__, catalog.listings),
    )
    async with async_engine.begin() as conn:
        if await conn.scalar(text("SELECT current_database()")) != "booktrade":
            raise ValueError("Connected database is not booktrade.")
        if not await conn.scalar(text("SELECT to_regclass('public.order_payments') IS NOT NULL")):
            raise ValueError("Run the existing Alembic migrations before seeding.")
        if apply:
            await conn.execute(text("SELECT pg_advisory_xact_lock(872004210191)"))
            inserted = {"users": await ensure_accounts(conn, accounts)}
            for table, rows in sections:
                inserted[table.name] = await insert_missing(conn, table, rows)
        counts = {}
        for table, rows in ((User.__table__, accounts), *sections):
            statement = select(text("count(*)")).select_from(table).where(matching_rows(table, rows))
            counts[table.name] = await conn.scalar(statement)
        stock = Listing.__table__
        states = (await conn.execute(
            select(stock.c.status, text("count(*)")).where(matching_rows(stock, catalog.listings)).group_by(stock.c.status)
        )).all()
    if apply:
        print("Inserted:", inserted)
    print("Demo rows in booktrade:", counts)
    print("Listing states:", dict(states))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--apply", action="store_true", help="Insert missing demo records")
    mode.add_argument("--check", action="store_true", help="Count existing demo records")
    args = parser.parse_args()
    try:
        asyncio.run(run(args.apply))
    except ValueError as exc:
        parser.exit(2, str(exc) + "\n")


if __name__ == "__main__":
    main()
