"""Poll one activity's consumer group. Unacknowledged work is recovered from its PEL."""

import argparse
import asyncio
import logging
from uuid import UUID, uuid4

from redis.asyncio import Redis
from redis.exceptions import RedisError
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import async_sessionmaker
from sqlmodel.ext.asyncio.session import AsyncSession

from src.db.main import async_engine
from src.outbox.service import Sessions

from .runtime import GROUP, REPAIR, FlashUnavailable, SaleKeys, decode, isolated_mode, redis_client
from .service import ActivityPaused, FlashSaleService

logger = logging.getLogger(__name__)


class StreamConsumer:
    def __init__(self, redis: Redis, sessions: Sessions, keys: SaleKeys, name: str, *, min_idle_ms: int = 10_000):
        self.redis, self.sessions, self.keys, self.name = redis, sessions, keys, name
        self.min_idle_ms = min_idle_ms
        self.cursor = "0-0"
        self.repair_cursor = 0
        self.service = FlashSaleService()

    async def process(self, message_id: str, fields: dict) -> None:
        try:
            purchase = decode(fields["purchase"])
        except (TypeError, KeyError, ValueError) as error:
            raise FlashUnavailable("Invalid flash Stream payload") from error
        if (purchase.activity_uid, purchase.generation) != (self.keys.activity, self.keys.generation):
            raise FlashUnavailable()
        async with self.sessions.begin() as session:
            result = await self.service.finalize(session, purchase, defer_paused=True)
            status = result.status
        # Even a known failure is a PG result. Never ACK an uncommitted transaction.
        await self.keys.finish(self.redis, purchase, message_id, status)

    async def repair_prepared(self) -> None:
        self.repair_cursor, records = await self.redis.hscan(
            self.keys.ledger, self.repair_cursor, match="r:*", count=100,
        )
        for key, raw in records.items():
            if '"status":"PROCESSING"' in raw:
                await self.redis.eval(REPAIR, 2, self.keys.ledger, self.keys.stream, self.keys.generation, key)

    async def poll(self, *, count: int = 16) -> int:
        await self.repair_prepared()
        stream = self.keys.stream
        pending = await self.redis.xpending(stream, GROUP)
        claimed = []
        if pending["pending"]:
            self.cursor, claimed, removed = await self.redis.xautoclaim(
                stream, GROUP, self.name, self.min_idle_ms, self.cursor, count=count,
            )
            if removed:
                raise FlashUnavailable("An unacknowledged Stream entry was removed")
        new = await self.redis.xreadgroup(GROUP, self.name, {stream: ">"}, count=count - len(claimed)) if (
            len(claimed) < count
        ) else []
        messages = claimed + [message for _, items in new for message in items]
        for message in messages:
            await self.process(*message)
        return len(messages)


async def run(keys: SaleKeys) -> None:
    sessions = async_sessionmaker(async_engine, class_=AsyncSession, expire_on_commit=False)
    try:
        async with redis_client() as redis:
            consumer = StreamConsumer(redis, sessions, keys, uuid4().hex)
            delay = 0.25
            while True:
                try:
                    count = await consumer.poll()
                    delay = 0.25
                    if count:
                        continue
                except (RedisError, SQLAlchemyError, FlashUnavailable, ActivityPaused) as error:
                    logger.warning("Flash consumer pass failed (%s)", type(error).__name__)
                    delay = min(10, delay * 2)
                await asyncio.sleep(delay)
    finally:
        await async_engine.dispose()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("activity_uid", type=UUID)
    parser.add_argument("generation", type=int)
    args = parser.parse_args()
    if not isolated_mode() or args.generation < 1:
        parser.error("Flash consumer requires isolated test mode and a positive generation")
    logging.basicConfig(level=logging.INFO)
    try:
        asyncio.run(run(SaleKeys(args.activity_uid, args.generation)))
    except KeyboardInterrupt:
        pass
