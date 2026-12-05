"""Redis Lua + Stream transport and fail-closed isolation gate for Trade Service flash sales."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
import json
from pathlib import Path
from urllib.parse import urlsplit
from uuid import UUID

from redis.asyncio import Redis
from sqlalchemy.engine import make_url

from bt_common.telemetry import safe_id

from ..config import get_settings
from ..models import TradeFlashActivity
from .service import Purchase

GROUP = "booktrade-orders"


def _load_script(name: str) -> str:
    return Path(__file__).with_name(f"{name}.lua").read_text(encoding="utf-8")


WARM = _load_script("warm")
ADMIT = _load_script("admit")
FINISH = _load_script("finish")
REPAIR = _load_script("repair")
RETURN = _load_script("return_stock")
FENCE = """
if redis.call('TYPE', KEYS[1]).ok == 'hash' then redis.call('HSET', KEYS[1], 'mode', 'fenced') end
return 1
"""


class FlashUnavailable(Exception):
    pass


def isolated_mode() -> bool:
    """Fail-closed flash admission gate.

    Disabled by default (FLASH_SALE_TEST_MODE=false, FLASH_SALE_DEMO_MODE=false).
    May be enabled ONLY for the isolated BT3 trade_db / bt3_trade + redis-critical + booktrade:bt3: prefix.
    """
    s = get_settings()
    pg = make_url(s.DATABASE_URL)
    redis = urlsplit(s.REDIS_URL)
    bt3_compose = (pg.host, pg.port, redis.hostname, redis.port) == ("postgres", 5432, "redis-critical", 6379)
    if s.FLASH_SALE_DEMO_MODE:
        return (
            not s.FLASH_SALE_TEST_MODE
            and bt3_compose
            and (pg.database, pg.username) == ("trade_db", "bt3_trade")
            and redis.path == "/0"
            and s.REDIS_KEY_PREFIX == "booktrade:bt3:demo:"
            and not pg.query
            and not redis.query
            and not redis.fragment
        )
    if not s.FLASH_SALE_TEST_MODE:
        return False
    if (pg.database, pg.username) != ("trade_db", "bt3_trade"):
        return False
    if not s.REDIS_KEY_PREFIX.startswith("booktrade:bt3:"):
        return False
    return bt3_compose and redis.path == "/0"


def redis_client() -> Redis:
    return Redis.from_url(get_settings().REDIS_URL, decode_responses=True, socket_connect_timeout=1, socket_timeout=2)


def encode(purchase: Purchase) -> str:
    return json.dumps(
        {
            "activity": str(purchase.activity_uid),
            "buyer": str(purchase.buyer_uid),
            "id": str(purchase.uid),
            "hash": purchase.request_hash,
            "generation": purchase.generation,
            "price": purchase.expected_price_cents,
            "accepted_at": purchase.accepted_at.isoformat(),
            "status": "PROCESSING",
            "trace_id": str(purchase.trace_id) if purchase.trace_id else None,
        },
        separators=(",", ":"),
    )


def decode(raw: str) -> Purchase:
    value = json.loads(raw)
    return Purchase(
        UUID(value["activity"]),
        UUID(value["buyer"]),
        UUID(value["id"]),
        value["hash"],
        int(value["generation"]),
        value["price"],
        datetime.fromisoformat(value["accepted_at"]),
        safe_id(value.get("trace_id")),
    )


@dataclass(frozen=True)
class SaleKeys:
    activity: UUID
    generation: int

    @property
    def base(self) -> str:
        return f"{get_settings().REDIS_KEY_PREFIX}flash:{{{self.activity}}}:{self.generation}"

    @property
    def ledger(self) -> str:
        return f"{self.base}:ledger"

    @property
    def stream(self) -> str:
        return f"{self.base}:stream"

    async def warm(self, redis: Redis, activity: TradeFlashActivity, seller: UUID) -> None:
        result = await redis.eval(
            WARM,
            2,
            self.ledger,
            self.stream,
            self.generation,
            activity.available,
            activity.starts_at.timestamp(),
            activity.ends_at.timestamp(),
            str(seller),
            GROUP,
            activity.quota,
        )
        if result != "OK":
            raise FlashUnavailable()

    async def admit(self, redis: Redis, purchase: Purchase) -> str:
        return await redis.eval(
            ADMIT,
            2,
            self.ledger,
            self.stream,
            self.generation,
            str(purchase.uid),
            str(purchase.buyer_uid),
            purchase.request_hash,
            purchase.accepted_at.timestamp(),
            encode(purchase),
            GROUP,
        )

    async def finish(self, redis: Redis, purchase: Purchase, message_id: str, status: str) -> None:
        done = await redis.eval(
            FINISH,
            2,
            self.ledger,
            self.stream,
            self.generation,
            str(purchase.uid),
            purchase.request_hash,
            status,
            GROUP,
            message_id,
        )
        if done != "OK":
            raise FlashUnavailable()

    async def fence(self, redis: Redis) -> None:
        await redis.eval(FENCE, 1, self.ledger)

    async def restore_cancelled(self, redis: Redis, order_uid: UUID, quantity: int) -> None:
        result = await redis.eval(RETURN, 1, self.ledger, self.generation, str(order_uid), quantity)
        if result != "OK":
            raise FlashUnavailable()
