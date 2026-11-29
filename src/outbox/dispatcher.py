"""Poll PostgreSQL for dispatchable Outbox events (or replay one failed event)."""

import argparse
import asyncio
from collections.abc import Callable
import logging
from uuid import UUID

from kombu.exceptions import OperationalError
from redis.exceptions import RedisError
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import async_sessionmaker
from sqlmodel.ext.asyncio.session import AsyncSession

from src.celery_tasks import consume_outbox
from src.daemon import shutdown_event, wait_or_stop
from src.db.main import async_engine

from .service import Claim, Sessions, claim_next, record_publish, replay_failed

logger = logging.getLogger(__name__)


def publish_to_celery(claim: Claim) -> None:
    app = consume_outbox.app
    options = {**app.conf.broker_transport_options, "socket_connect_timeout": 3, "socket_timeout": 5}
    with app.connection_for_write(transport_options=options) as connection:
        consume_outbox.apply_async(
            (str(claim.event_id), str(claim.token)), connection=connection, retry=False, ignore_result=True,
        )


async def dispatch_one(sessions: Sessions, publish: Callable[[Claim], None] = publish_to_celery) -> bool:
    claim = await claim_next(sessions)
    if claim is None:
        return False
    try:
        await asyncio.to_thread(publish, claim)
    except (OperationalError, RedisError, OSError):
        await record_publish(sessions, claim, published=False)
    else:
        await record_publish(sessions, claim, published=True)
    return True


async def run(event_id: UUID | None) -> None:
    sessions = async_sessionmaker(async_engine, class_=AsyncSession, expire_on_commit=False)
    try:
        if event_id is not None:
            if not await replay_failed(sessions, event_id):
                raise SystemExit("Event does not exist or is not FAILED")
            return
        stop = shutdown_event()
        while not stop.is_set():
            try:
                if await dispatch_one(sessions):
                    continue
            except (SQLAlchemyError, OSError) as error:
                logger.warning("Outbox dispatch pass failed: %s", type(error).__name__)
            await wait_or_stop(stop, 1)
    finally:
        await async_engine.dispose()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--replay", type=UUID, metavar="EVENT_ID")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO)
    try:
        asyncio.run(run(args.replay))
    except KeyboardInterrupt:
        pass
