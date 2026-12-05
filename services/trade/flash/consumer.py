"""Redis Stream consumer for Trade Service flash sales (runs on-demand when isolated_mode() is enabled)."""

from __future__ import annotations

import logging

from redis.asyncio import Redis

from bt_common.telemetry import emit, traced

from ..outbox import Sessions
from .runtime import GROUP, REPAIR, FlashUnavailable, SaleKeys, decode
from .service import FlashSaleService

logger = logging.getLogger("booktrade.trade.flash")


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
                emit(
                    "order.committed",
                    service="trade",
                    order_id=created,
                    flash_request_id=purchase.uid,
                    lane="flash_stream",
                )
            await self.keys.finish(self.redis, purchase, message_id, status)
            emit("flash.ack", service="trade", flash_request_id=purchase.uid, order_id=order_id, outcome=status)

    async def repair_prepared(self) -> None:
        self.repair_cursor, records = await self.redis.hscan(
            self.keys.ledger, self.repair_cursor, match="r:*", count=100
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
                stream, GROUP, self.name, self.min_idle_ms, self.cursor, count=count
            )
            if removed:
                raise FlashUnavailable("An unacknowledged Stream entry was removed")
        new = (
            await self.redis.xreadgroup(GROUP, self.name, {stream: ">"}, count=count - len(claimed))
            if len(claimed) < count
            else []
        )
        messages = claimed + [message for _, items in new for message in items]
        for message in messages:
            await self.process(*message)
        return len(messages)
