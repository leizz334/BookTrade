import asyncio
import re
import socket
from uuid import uuid4

from celery.contrib.testing.worker import start_worker
from sqlalchemy import func, update
from sqlalchemy.ext.asyncio import async_sessionmaker
from sqlmodel import select
from sqlmodel.ext.asyncio.session import AsyncSession

from src.auth.notifications import mail
from src.books import invalidation
from src.books.cache import book_detail_cache, cache_redis
from src.celery_tasks import c_app, consume_outbox
from src.config import Config
from src.db.main import async_engine
from src.db.models import OutboxEvent
from src.outbox.dispatcher import dispatch_one

from test_authentication import AUTH
from test_authorization import book_resources, sign_in
from test_book_cache import BOOKS
from test_registration import verification_events


def test_business_outbox_recovers_registration_and_cache_without_request_retry(run_api, identity, monkeypatch):
    queue = f"outbox-business-{uuid4().hex}"
    sessions = async_sessionmaker(async_engine, class_=AsyncSession, expire_on_commit=False)
    messages = []

    async def capture_smtp(message):
        messages.append(message)

    monkeypatch.setattr(mail, "send_message", capture_smtp)

    def publish(claim):
        # Two actual Celery messages with the same token must not run SMTP twice.
        for _ in range(2):
            consume_outbox.apply_async((str(claim.event_id), str(claim.token)), queue=queue, retry=False)

    async def wait_event(event_id, attempts, status, *, error=None):
        async with asyncio.timeout(15):
            while True:
                async with sessions() as session:
                    event = await session.get_one(OutboxEvent, event_id)
                if (event.attempts, event.status, event.last_error) == (attempts, status, error):
                    return event
                await asyncio.sleep(0.05)

    async def scenario(client):
        redis = book_detail_cache.redis
        try:
            result = await client.post(f"{AUTH}/signup", json=identity())
            assert result.status_code == 201
            [intent] = await verification_events(result.json()["user"]["uid"])
            assert intent.status == "PENDING" and not messages  # no publisher in the request
            with start_worker(c_app, queues=[queue], perform_ping_check=False):
                assert await dispatch_one(sessions, publish)
                await wait_event(intent.event_id, 1, "COMPLETED")
                [message] = messages
                assert message.recipients == [identity()["email"]]
                token = re.search(r'/verify/([^\"]+)', message.body)[1]
                assert (await client.get(f"{AUTH}/verify/{token}")).status_code == 200

                owner, headers = await sign_in(client, identity("b"))
                async with book_resources(owner) as records:
                    uid = records["book"]
                    path = f"{BOOKS}/{uid}"
                    old = (await client.get(path)).json()
                    with socket.socket() as closed:
                        closed.bind(("127.0.0.1", 0))
                        offline = f"redis://127.0.0.1:{closed.getsockname()[1]}/15"
                        async with cache_redis(offline) as unavailable:
                            with monkeypatch.context() as fault:
                                fault.setattr(book_detail_cache, "redis", unavailable)
                                assert (await client.patch(path, headers=headers, json={"title": "Updated"})).status_code == 200
                        assert await redis.exists(book_detail_cache.key(uid))
                        assert (await client.get(path)).json() == old
                        async with sessions() as session:
                            event = (await session.exec(select(OutboxEvent).where(
                                OutboxEvent.event_type == invalidation.INVALIDATE_DETAIL,
                                OutboxEvent.payload["book_uids"][0].as_string() == str(uid),
                            ))).one()
                        # The second signup was already verified, so its email delivery no-ops.
                        assert await dispatch_one(sessions, publish)
                        with monkeypatch.context() as fault:
                            fault.setattr(invalidation, "cache_redis", lambda _: cache_redis(offline))
                            assert await dispatch_one(sessions, publish)
                            failed = await wait_event(event.event_id, 1, "DELIVERED", error="handler_failed")
                            assert failed.claim_token is None
                    assert await redis.exists(book_detail_cache.key(uid))
                    async with sessions.begin() as session:
                        await session.exec(update(OutboxEvent).where(OutboxEvent.event_id == event.event_id)
                                           .values(available_at=func.clock_timestamp()))
                    assert await dispatch_one(sessions, publish)
                    await wait_event(event.event_id, 2, "COMPLETED")
                    assert not await redis.exists(book_detail_cache.key(uid))
                    assert (await client.get(path)).json()["title"] == "Updated"
                    # Simulate a delayed invalidation from before the latest refresh.
                    await invalidation.deliver_invalidation(sessions, event.payload)
                    await invalidation.deliver_invalidation(sessions, event.payload)
                    assert not await redis.exists(book_detail_cache.key(uid))
                    assert (await client.get(path)).json()["title"] == "Updated"
                assert len(messages) == 1
        finally:
            prefix = Config.REDIS_KEY_PREFIX
            await redis.delete(f"{prefix}{queue}", f"{prefix}_kombu.binding.{queue}")

    run_api(scenario)
