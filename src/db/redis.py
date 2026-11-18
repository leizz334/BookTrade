import redis.asyncio as aioredis

from src.config import Config

JTI_EXPIRY = 3600
JTI_KEY_PREFIX = f"{Config.REDIS_KEY_PREFIX}jti:" if Config.REDIS_KEY_PREFIX else ""

token_blocklist = aioredis.from_url(Config.REDIS_URL)

async def add_jti_to_blocklist(jti: str) -> None:
    await token_blocklist.set(name=f"{JTI_KEY_PREFIX}{jti}", value="", ex=JTI_EXPIRY)


async def token_in_blocklist(jti: str) -> bool:
    return await token_blocklist.get(f"{JTI_KEY_PREFIX}{jti}") is not None