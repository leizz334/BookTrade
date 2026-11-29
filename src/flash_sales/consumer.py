"""Poll one activity's consumer group. Unacknowledged work is recovered from its PEL."""

import argparse
import asyncio
import logging
from datetime import UTC, datetime
from uuid import UUID, uuid4

from prometheus_client import start_http_server
from redis.asyncio import Redis
from redis.exceptions import RedisError
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import async_sessionmaker
from sqlmodel import select
from sqlmodel.ext.asyncio.session import AsyncSession

from src.config import Config
from src.observability.telemetry import ORDERS, STREAM, emit, traced
from src.daemon import shutdown_event, wait_or_stop
from src.db.main import async_engine
from src.db.models import FlashActivity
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
        with traced(purchase.trace_id):
            async with self.sessions.begin() as session:
                result = await self.service.finalize(session, purchase, defer_paused=True)
                status, order_id = result.status, result.order_uid
                created = session.info.get("flash_order_committed")
            if created:
                ORDERS.labels("flash_stream").inc()
                emit("order.committed", order_id=created, flash_request_id=purchase.uid, lane="flash_stream")
            await self.keys.finish(self.redis, purchase, message_id, status)
            age = max(0, (datetime.now(UTC) - purchase.accepted_at).total_seconds())
            STREAM.labels(status).observe(age)
            emit("flash.ack", flash_request_id=purchase.uid, order_id=order_id, outcome=status)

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


async def run(keys: SaleKeys | None) -> None:
    sessions = async_sessionmaker(async_engine, class_=AsyncSession, expire_on_commit=False)
    if Config.METRICS_PORT:
        start_http_server(Config.METRICS_PORT)
    stop = shutdown_event()
    try:
        async with redis_client() as redis:
            consumers: dict[SaleKeys, StreamConsumer] = {}
            delay = .25
            while not stop.is_set():
                try:
                    if keys is None:
                        async with sessions() as session:
                            active = (await session.exec(select(FlashActivity.uid, FlashActivity.generation).where(
                                FlashActivity.status == "ACTIVE", FlashActivity.admission_mode == "REDIS",
                            ))).all()
                        wanted = [SaleKeys(uid, generation) for uid, generation in active]
                    else:
                        wanted = [keys]
                    consumers = {key: consumers.get(key) or StreamConsumer(redis, sessions, key, uuid4().hex)
                                 for key in wanted}
                    count = 0
                    failed = False
                    for consumer in consumers.values():
                        if stop.is_set():
                            break
                        try:
                            count += await consumer.poll()
                        except (RedisError, SQLAlchemyError, FlashUnavailable, ActivityPaused) as error:
                            failed = True
                            logger.warning("Flash consumer pass failed (%s)", type(error).__name__)
                    if count and not failed:
                        continue
                    delay = min(10, delay * 2) if failed else .25
                except SQLAlchemyError as error:
                    logger.warning("Flash discovery failed (%s)", type(error).__name__)
                    delay = min(10, delay * 2)
                await wait_or_stop(stop, delay)
    finally:
        await async_engine.dispose()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("activity_uid", type=UUID, nargs="?")
    parser.add_argument("generation", type=int, nargs="?")
    parser.add_argument("--watch", action="store_true", help="Follow active activities in the isolated test database")
    args = parser.parse_args()
    if not isolated_mode():
        parser.error("Flash consumer requires isolated test mode")
    if args.watch and (args.activity_uid is not None or args.generation is not None):
        parser.error("Use either --watch or an activity/generation pair")
    if not args.watch and (args.activity_uid is None or args.generation is None or args.generation < 1):
        parser.error("Provide an activity and positive generation, or --watch")
    logging.basicConfig(level=logging.INFO)
    try:
        asyncio.run(run(None if args.watch else SaleKeys(args.activity_uid, args.generation)))
    except KeyboardInterrupt:
        pass
