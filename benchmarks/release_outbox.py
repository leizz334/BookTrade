"""Match direct cache deletion tasks against Outbox delivery, including the post-commit gap."""
import argparse
import asyncio
import csv
from pathlib import Path
from time import perf_counter
from uuid import uuid4

from celery.contrib.testing.worker import start_worker
from redis.asyncio import Redis
from sqlalchemy import delete, func, update
from sqlalchemy.ext.asyncio import async_sessionmaker
from sqlmodel.ext.asyncio.session import AsyncSession

from benchmarks.load_contracts import isolated_endpoints
from src.books.cache import BookDetailCache
from src.books.invalidation import INVALIDATE_DETAIL, deliver_invalidation
from src.celery_tasks import c_app, consume_outbox
from src.config import Config
from src.db.main import async_engine
from src.db.models import OutboxEvent, Tag
from src.outbox.dispatcher import dispatch_one
from src.outbox.service import claim_next, enqueue


@c_app.task(name='booktrade.release.direct_cache', ignore_result=True)
def direct(book, namespace):
    asyncio.run(deliver_invalidation(None, {'book_uids':[book],'cache_prefix':namespace}))


async def main(output):
    isolated_endpoints(Config.DATABASE_URL, Config.REDIS_URL, Config.REDIS_KEY_PREFIX)
    output.mkdir(parents=True)
    queue = 'release-outbox-'+uuid4().hex
    namespace = f'{Config.REDIS_KEY_PREFIX}{queue}:'
    sessions = async_sessionmaker(async_engine,class_=AsyncSession,expire_on_commit=False)
    events, tags, keys, records = [], [], [], []
    try:
        async with async_engine.connect() as conn:
            assert tuple((await conn.exec_driver_sql('SELECT current_database(), current_user')).one()) == (
                'booktrade_test','booktrade_test',
            )
            assert not (await conn.exec_driver_sql('SELECT EXISTS (SELECT 1 FROM outbox_events)')).scalar_one()
        async with Redis.from_url(Config.REDIS_URL) as redis:
            with start_worker(c_app, queues=[queue], perform_ping_check=False):
                for rep in range(1,4):
                    for durable,cut in ((False,False),(True,False),(False,True),(True,True)):
                        uid = uuid4()
                        tag = uuid4()
                        tags.append(tag)
                        key = BookDetailCache(redis,namespace).key(uid)
                        keys.append(key)
                        await redis.set(key,'stale',ex=60)
                        started = perf_counter()
                        async with sessions.begin() as session:
                            session.add(Tag(uid=tag,name=f'release-{tag}'))
                            if durable:
                                event = enqueue(session,INVALIDATE_DETAIL,{'book_uids':[str(uid)],'cache_prefix':namespace})
                                events.append(event)
                        if durable:
                            if cut:
                                abandoned = await claim_next(sessions)
                                assert abandoned.event_id==event
                                async with sessions.begin() as session:
                                    await session.exec(update(OutboxEvent).where(OutboxEvent.event_id==event)
                                                       .values(available_at=func.clock_timestamp()))
                            assert await dispatch_one(sessions,lambda claim: consume_outbox.apply_async(
                                (str(claim.event_id),str(claim.token)),queue=queue,retry=False))
                        elif not cut:
                            direct.apply_async((str(uid),namespace),queue=queue,retry=False)
                        if durable or not cut:
                            async with asyncio.timeout(8):
                                while await redis.exists(key):
                                    await asyncio.sleep(.01)
                                if durable:
                                    while True:
                                        async with sessions() as session:
                                            row = await session.get_one(OutboxEvent,event)
                                        if row.status=='COMPLETED':
                                            assert row.attempts==(2 if cut else 1)
                                            break
                                        await asyncio.sleep(.02)
                        else:
                            await asyncio.sleep(.3)
                            assert await redis.get(key)==b'stale'
                        records.append({'repeat':rep,'delivery':'outbox' if durable else 'direct',
                                        'simulated_postcommit_cut':int(cut),'completed':int(durable or not cut),
                                        'observed_ms':round((perf_counter()-started)*1000,3),
                                        'lease_forced_due':int(durable and cut)})
            with (output/'delivery.csv').open('w',newline='') as file:
                writer=csv.DictWriter(file,fieldnames=list(records[0]))
                writer.writeheader()
                writer.writerows(records)
            print(records)
    finally:
        async with sessions.begin() as session:
            await session.exec(delete(OutboxEvent).where(OutboxEvent.event_id.in_(events)))
            await session.exec(delete(Tag).where(Tag.uid.in_(tags)))
        async with Redis.from_url(Config.REDIS_URL) as redis:
            await redis.delete(*keys,f'{Config.REDIS_KEY_PREFIX}{queue}',f'{Config.REDIS_KEY_PREFIX}_kombu.binding.{queue}')
        await async_engine.dispose()


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output',type=Path,required=True)
    asyncio.run(main(parser.parse_args().output.resolve()))
