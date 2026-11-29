"""Create synthetic Browser QA data only in booktrade_test and its private Redis namespace."""

import argparse
import asyncio
import base64
import json
import re
import secrets
from unittest.mock import patch
from datetime import date, timedelta
from pathlib import Path
from uuid import UUID, uuid4

from redis.asyncio import Redis
from sqlalchemy import delete, func, text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import async_sessionmaker
from sqlmodel import select
from sqlmodel.ext.asyncio.session import AsyncSession

from src.auth.notifications import VERIFY_EMAIL, deliver_verification, mail
from src.auth.utils import generate_passwd_hash
from src.books.invalidation import INVALIDATE_DETAIL
from src.config import Config
from src.db.main import async_engine
from src.db.models import Book, FlashActivity, FlashRequest, Listing, Order, OutboxEvent, Tag, User
from src.flash_sales.admission import activate
from src.flash_sales.consumer import StreamConsumer
from src.flash_sales.inventory import RETURN_FLASH_STOCK
from src.flash_sales.runtime import SaleKeys, isolated_mode, redis_client
from src.flash_sales.schemas import FlashActivityCreate
from src.flash_sales.service import FlashSaleService


def require_isolation():
    if make_url(Config.DATABASE_URL).database != "booktrade_test":
        raise SystemExit("Browser fixtures require booktrade_test.")
    if not Config.REDIS_URL.rstrip("/").endswith("/15") or not re.fullmatch(
        r"booktrade:test:frontend:[0-9a-f]{12}:", Config.REDIS_KEY_PREFIX
    ):
        raise SystemExit("Use Redis DB 15 with a unique booktrade:test:frontend:<12 hex>: prefix.")


async def seed(path: Path):
    if path.exists():
        raise SystemExit("Clean up the previous fixture before seeding again.")
    run = uuid4().hex[:6]
    password = secrets.token_urlsafe(20)
    seller_uid, buyer_uid = uuid4(), uuid4()
    seller = f"seller-{run}@example.com"
    buyer = f"buyer-{run}@example.com"
    signup = f"signup-{run}@example.com"
    admin_uid = uuid4()
    admin = f"admin-{run}@example.com"
    data = {
        "prefix": Config.REDIS_KEY_PREFIX,
        "signup": {"email": signup, "username": f"f{run}"},
        "seller": {"email": seller, "password": password, "uid": str(seller_uid)},
        "buyer": {"email": buyer, "password": password, "uid": str(buyer_uid)},
        "admin": {"email": admin, "password": password, "uid": str(admin_uid)},
        "tag": f"阅读札记-{run}",
        "books": [],
        "featured": [],
    }
    books = (
        ("写给山野的信", "林怀谷", "远山出版社", None),
        ("漫游者的书房", "顾南风", "页间书局", 3600),
        ("植物的日常", "陈野", "山野读物", 2900),
        ("设计的温度", "周知远", "城市文化出版社", 4250),
        ("把日子过成诗", "沈云间", "三月书局", 3200),
        ("城市里的植物笔记", "许静川", "青藤出版社", 2880),
    )
    password_hash = generate_passwd_hash(password)
    async with async_engine.begin() as conn:
        if await conn.scalar(text("SELECT current_database()")) != "booktrade_test":
            raise RuntimeError("Connected database is not booktrade_test.")
        await conn.execute(User.__table__.insert(), [
            dict(uid=seller_uid, username=f"s{run}", email=seller, first_name="书屋", last_name="李",
                 role="user", is_verified=True, password_hash=password_hash),
            dict(uid=buyer_uid, username=f"b{run}", email=buyer, first_name="小舟", last_name="陈",
                 role="user", is_verified=True, password_hash=password_hash),
            dict(uid=admin_uid, username=f"a{run}", email=admin, first_name="书库", last_name="管理员",
                 role="admin", is_verified=True, password_hash=password_hash),
        ])
        for title, author, publisher, price in books:
            book_uid = uuid4()
            data["books"].append({"uid": str(book_uid), "title": title})
            await conn.execute(Book.__table__.insert().values(
                uid=book_uid, title=title, author=author, publisher=publisher,
                published_date=date(2024, 6, 12), page_count=232, language="zh", user_uid=seller_uid,
            ))
            if price is not None:
                listing_uid = uuid4()
                await conn.execute(Listing.__table__.insert().values(
                    uid=listing_uid, book_uid=book_uid, seller_uid=seller_uid,
                    price_cents=price, stock=5,
                ))
                data["featured"].insert(0, str(listing_uid))
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
    if isolated_mode():
        sessions = async_sessionmaker(async_engine, class_=AsyncSession, expire_on_commit=False)
        data["activities"] = []
        async with redis_client() as redis:
            for listing in data["featured"][1:3]:
                async with sessions() as session:
                    now = (await session.exec(select(func.clock_timestamp()))).one()
                    actor = await session.get_one(User, seller_uid)
                    activity = await FlashSaleService().create(FlashActivityCreate(
                        listing_uid=listing, price_cents=550, quota=1,
                        starts_at=now - timedelta(minutes=5), ends_at=now + timedelta(hours=2),
                    ), session, actor=actor)
                    data["activities"].append(str(activity.uid))
                    path.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
                    await activate(session, redis, activity.uid, actor)
    print("Browser fixture seeded in booktrade_test.")


async def cleanup(path: Path, data):
    async with async_engine.begin() as conn:
        users = [UUID(data[role]["uid"]) for role in ("seller", "buyer", "admin") if role in data]
        if await conn.scalar(text("SELECT current_database()")) != "booktrade_test":
            raise RuntimeError("Connected database is not booktrade_test.")
        signup = await conn.scalar(text("SELECT uid FROM users WHERE email = :email"), {"email": data["signup"]["email"]})
        if signup is not None:
            users.append(signup)
            await conn.execute(delete(OutboxEvent).where(
                OutboxEvent.event_type == VERIFY_EMAIL, OutboxEvent.payload["user_uid"].as_string() == str(signup),
            ))
        await conn.execute(delete(OutboxEvent).where(
            OutboxEvent.event_type == INVALIDATE_DETAIL,
            OutboxEvent.payload["cache_prefix"].as_string() == data["prefix"],
        ))
        activities = [UUID(uid) for uid in data.get("activities", [])]
        await conn.execute(delete(OutboxEvent).where(
            OutboxEvent.event_type == RETURN_FLASH_STOCK,
            OutboxEvent.payload["activity_uid"].as_string().in_([str(uid) for uid in activities]),
        ))
        await conn.execute(delete(FlashRequest).where(FlashRequest.activity_uid.in_(activities)))
        await conn.execute(delete(Order.__table__).where(Order.buyer_uid.in_(users)))
        await conn.execute(delete(FlashActivity).where(FlashActivity.uid.in_(activities)))
        await conn.execute(delete(Listing.__table__).where(Listing.seller_uid.in_(users)))
        await conn.execute(delete(Book.__table__).where(Book.user_uid.in_(users)))
        if "tag" in data:
            await conn.execute(delete(Tag.__table__).where(Tag.name.in_([data["tag"], data["tag"] + "-更新"])))
        await conn.execute(delete(User.__table__).where(User.uid.in_(users)))
    async with Redis.from_url(Config.REDIS_URL) as redis:
        async for key in redis.scan_iter(match=data["prefix"] + "*"):
            await redis.delete(key)
    path.unlink()
    print("Browser fixture rows and its private Redis namespace removed.")


async def verification_link(email):
    sessions = async_sessionmaker(async_engine, class_=AsyncSession)
    async with sessions() as session:
        uid = (await session.exec(select(User.uid).where(User.email == email))).one()
        payload = (await session.exec(select(OutboxEvent.payload).where(
            OutboxEvent.event_type == VERIFY_EMAIL,
            OutboxEvent.payload["user_uid"].as_string() == str(uid),
        ).order_by(OutboxEvent.created_at.desc()).limit(1))).one_or_none()
    if payload is None:
        raise SystemExit("Expected verification intent in booktrade_test.")
    # Browser checks use the same message builder without transmitting email.
    with patch.object(mail, "send_message") as capture:
        await deliver_verification(sessions, payload)
        messages = capture.await_args_list
    if messages:
        return re.search(r'href="([^"]+)"', messages[0].args[0].body)[1]
    raise SystemExit("Expected a verification link for an unverified account.")


async def email_link(data, kind):
    email = data["signup"]["email"]
    if kind == "verify":
        print(await verification_link(email))
        return
    queue = Config.REDIS_KEY_PREFIX + "celery"
    async with Redis.from_url(Config.REDIS_URL) as redis:
        for raw in await redis.lrange(queue, 0, 99):
            message = json.loads(raw)
            args = json.loads(base64.b64decode(message["body"]))[0]
            if len(args) != 3 or args[0] != [email]:
                continue
            match = re.search(r'href="([^"]+/auth/' + kind + r'/[A-Za-z0-9_.-]+)"', args[2])
            if match:
                print(match.group(1))
                return
    raise SystemExit("Expected email was not queued in isolated Redis.")


async def drain(data, uid):
    if not isolated_mode() or uid not in data.get("activities", []):
        raise SystemExit("Only a seeded flash activity in isolated test mode may be drained.")
    sessions = async_sessionmaker(async_engine, class_=AsyncSession, expire_on_commit=False)
    async with redis_client() as redis:
        worker = StreamConsumer(redis, sessions, SaleKeys(UUID(uid), 1), "browser-qa")
        assert await worker.poll() == 1


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("seed", "cleanup", "email-link", "drain"))
    parser.add_argument("--fixture", type=Path, default=Path("frontend/.e2e-fixture.json"))
    parser.add_argument("--kind", choices=("verify", "password-reset-confirm"), default="verify")
    parser.add_argument("--activity")
    args = parser.parse_args()
    require_isolation()
    try:
        if args.command == "seed":
            await seed(args.fixture)
        else:
            data = json.loads(args.fixture.read_text(encoding="utf-8"))
            if data["prefix"] != Config.REDIS_KEY_PREFIX:
                raise SystemExit("Active Redis prefix differs from fixture metadata.")
            if args.command == "cleanup":
                await cleanup(args.fixture, data)
            elif args.command == "drain":
                await drain(data, args.activity)
            else:
                await email_link(data, args.kind)
    finally:
        await async_engine.dispose()


if __name__ == "__main__":
    asyncio.run(main())
