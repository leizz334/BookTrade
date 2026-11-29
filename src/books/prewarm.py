"""Manually prewarm a bounded set of currently popular books; never scheduled by default."""

import argparse
import asyncio
from datetime import UTC, datetime
from functools import partial

from sqlmodel import select

from src.db.main import async_engine
from src.db.models import Book

from .cache import book_detail_cache
from .ranking import MAX_CANDIDATES, Window, candidates
from .service import BookService, detail_sessions

MAX_PREWARM = 20


async def prewarm(window: Window = "day", limit: int = 10, *, now: datetime | None = None) -> int:
    if not 1 <= limit <= MAX_PREWARM:
        raise ValueError("Prewarm limit is out of range")
    ordered = await candidates(window, MAX_CANDIDATES, now=now or datetime.now(UTC))
    if not ordered:
        return 0

    async def find_live():
        async with detail_sessions() as session:
            query = select(Book.uid).where(Book.uid.in_([uid for uid, _ in ordered]))
            return set((await session.exec(query)).all())

    valid = await book_detail_cache.load_origin(find_live)
    books = [uid for uid, _ in ordered if uid in valid][:limit]
    service = BookService()
    for uid in books:
        # Acquire the existing lease before reading detail; do not reuse a pre-lock snapshot.
        await book_detail_cache.get_or_load(uid, partial(service.load_detail, uid))
    return len(books)


async def main(window: Window, limit: int) -> None:
    try:
        print(f"Popular candidates processed: {await prewarm(window, limit)}")
    finally:
        await book_detail_cache.redis.aclose()
        await async_engine.dispose()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--window", choices=("day", "week"), default="day")
    parser.add_argument("--limit", type=int, choices=range(1, MAX_PREWARM + 1), default=10, metavar="1..20")
    args = parser.parse_args()
    asyncio.run(main(args.window, args.limit))
