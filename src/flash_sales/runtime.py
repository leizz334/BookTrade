"""Redis transport for flash sales. All admission keys share an activity hash tag."""

import json
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from urllib.parse import urlsplit
from uuid import UUID

from redis.asyncio import Redis
from sqlalchemy.engine import make_url

from src.config import Config
from src.db.models import FlashActivity
from src.observability.telemetry import safe_id

from .service import Purchase

GROUP = "booktrade-orders"


def script(name: str) -> str:
    return Path(__file__).with_name(f"{name}.lua").read_text(encoding="utf-8")


WARM = script("warm")
ADMIT = script("admit")
FINISH = script("finish")
REPAIR = script("repair")
RETURN = script("return_stock")
FENCE = """
if redis.call('TYPE', KEYS[1]).ok == 'hash' then redis.call('HSET', KEYS[1], 'mode', 'fenced') end
return 1
"""


class FlashUnavailable(Exception):
    pass


def isolated_mode() -> bool:
    pg = make_url(Config.DATABASE_URL)
    redis = urlsplit(Config.REDIS_URL)
    compose = (pg.host, pg.port, redis.hostname, redis.port) == ("db", 5432, "redis-critical", 6379)
    # Independent opt-in, exact demo identity/namespace and internal Compose endpoints.
    # A production DB, a test flag or a similar-looking prefix cannot enable this gate.
    if Config.FLASH_SALE_DEMO_MODE:
        return (not Config.FLASH_SALE_TEST_MODE and compose
                and (pg.database, pg.username) == ("booktrade_demo", "booktrade_demo")
                and redis.path == "/0" and Config.REDIS_KEY_PREFIX == "booktrade:demo:"
                and not pg.query and not redis.query and not redis.fragment)
    if not Config.FLASH_SALE_TEST_MODE:
        return False
    if (pg.database, pg.username) != ("booktrade_test", "booktrade_test") or redis.path != "/15":
        return False
    if not Config.REDIS_KEY_PREFIX.startswith("booktrade:test:"):
        return False
    local = pg.host == redis.hostname == "127.0.0.1" and (pg.port, redis.port) == (15432, 16379)
    return local or compose


def redis_client() -> Redis:
    return Redis.from_url(Config.REDIS_URL, decode_responses=True, socket_connect_timeout=1, socket_timeout=2)


def encode(purchase: Purchase) -> str:
    return json.dumps({
        "activity": str(purchase.activity_uid), "buyer": str(purchase.buyer_uid), "id": str(purchase.uid),
        "hash": purchase.request_hash, "generation": purchase.generation, "price": purchase.expected_price_cents,
        "accepted_at": purchase.accepted_at.isoformat(), "status": "PROCESSING",
        "trace_id": str(purchase.trace_id) if purchase.trace_id else None,
    }, separators=(",", ":"))


def decode(raw: str) -> Purchase:
    value = json.loads(raw)
    return Purchase(UUID(value["activity"]), UUID(value["buyer"]), UUID(value["id"]), value["hash"],
                    int(value["generation"]), value["price"], datetime.fromisoformat(value["accepted_at"]), safe_id(value.get("trace_id")))


@dataclass(frozen=True)
class SaleKeys:
    activity: UUID
    generation: int

    @property
    def base(self) -> str:
        return f"{Config.REDIS_KEY_PREFIX}flash:{{{self.activity}}}:{self.generation}"

    @property
    def ledger(self) -> str:
        return f"{self.base}:ledger"

    @property
    def stream(self) -> str:
        return f"{self.base}:stream"

    async def warm(self, redis: Redis, activity: FlashActivity, seller: UUID) -> None:
        result = await redis.eval(WARM, 2, self.ledger, self.stream, self.generation, activity.available,
                                  activity.starts_at.timestamp(), activity.ends_at.timestamp(), str(seller), GROUP, activity.quota)
        if result != "OK":
            raise FlashUnavailable()

    async def admit(self, redis: Redis, purchase: Purchase) -> str:
        return await redis.eval(ADMIT, 2, self.ledger, self.stream, self.generation, str(purchase.uid),
                                str(purchase.buyer_uid), purchase.request_hash, purchase.accepted_at.timestamp(),
                                encode(purchase), GROUP)

    async def finish(self, redis: Redis, purchase: Purchase, message_id: str, status: str) -> None:
        done = await redis.eval(FINISH, 2, self.ledger, self.stream, self.generation, str(purchase.uid),
                                purchase.request_hash, status, GROUP, message_id)
        if done != "OK":
            raise FlashUnavailable()

    async def fence(self, redis: Redis) -> None:
        await redis.eval(FENCE, 1, self.ledger)

    async def restore_cancelled(self, redis: Redis, order_uid: UUID, quantity: int) -> None:
        result = await redis.eval(RETURN, 1, self.ledger, self.generation, str(order_uid), quantity)
        if result != "OK":
            raise FlashUnavailable()
