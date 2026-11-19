from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlmodel.ext.asyncio.session import AsyncSession

from src.config import Config

from .service import OrderService


async def scan_expired_batch(
    sessions: async_sessionmaker[AsyncSession], batch_size: int, service: OrderService,
) -> dict[str, int | float]:
    delays = []
    for _ in range(batch_size):
        # Each order has its own transaction so a restart preserves earlier commits.
        async with sessions() as session:
            delay = await service.cancel_next_expired(session)
        if delay is None:
            break
        delays.append(delay)
    return {"cancelled_count": len(delays), "max_delay_seconds": max(delays, default=0.0)}


async def scan_expired_orders(batch_size: int) -> dict[str, int | float]:
    # This engine lives only inside the event loop created for this Celery invocation.
    engine = create_async_engine(Config.DATABASE_URL, hide_parameters=True, pool_size=1, max_overflow=0)
    try:
        sessions = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
        return await scan_expired_batch(sessions, batch_size, OrderService())
    finally:
        await engine.dispose()
