"""One bounded observer for shared database and Redis gauges."""
import asyncio
import math

from prometheus_client import Gauge, start_http_server
from redis.asyncio import Redis
from redis.exceptions import RedisError, ResponseError
from sqlalchemy.exc import SQLAlchemyError

from src.config import Config
from src.daemon import shutdown_event, wait_or_stop
from src.db.main import async_engine
from src.flash_sales.runtime import GROUP, SaleKeys
from src.observability.telemetry import emit

DEP = Gauge('booktrade_dependency_up', 'Dependency probe success (1/0)', ('dependency',))
BACKLOG = Gauge('booktrade_outbox_backlog', 'Durable event counts by current state', ('state',))
OLDEST = Gauge('booktrade_outbox_oldest_seconds', 'Age of oldest pending/delivered event')
INVENTORY = Gauge('booktrade_inventory_mismatches', 'Listings or activities out of balance')
STREAM_STATE = Gauge('booktrade_stream_backlog', 'Pending or unread across active Redis groups', ('kind',))
QUEUE = Gauge('booktrade_celery_queue_depth', 'Queued default Celery messages across broker priorities')
PG = Gauge('booktrade_pg_connections', 'PostgreSQL connections to the current database')
STATES = ('PENDING', 'DELIVERED', 'FAILED', 'COMPLETED')


async def pg_snapshot():
    async with asyncio.timeout(2), async_engine.connect() as conn:
        await conn.exec_driver_sql('SET LOCAL statement_timeout = 1500')
        states = dict((await conn.exec_driver_sql('SELECT status, count(*) FROM outbox_events GROUP BY status')).all())
        age = (await conn.exec_driver_sql("""
            SELECT coalesce(extract(epoch FROM (now()-min(created_at))),0)
            FROM outbox_events WHERE status IN ('PENDING','DELIVERED')
        """)).scalar_one()
        drift = (await conn.exec_driver_sql("""
          SELECT (SELECT count(*) FROM listings l LEFT JOIN
                 (SELECT listing_uid, sum(available::bigint+reserved) AS units FROM flash_activities GROUP BY listing_uid) a
                 ON l.uid=a.listing_uid WHERE l.flash_stock<>coalesce(a.units,0)) +
                 (SELECT count(*) FROM flash_activities a LEFT JOIN
                 (SELECT flash_activity_uid, count(*) FILTER (WHERE status='PENDING_PAYMENT') AS reserved,
                         count(*) FILTER (WHERE status='PAID') AS sold
                    FROM orders WHERE flash_activity_uid IS NOT NULL GROUP BY flash_activity_uid) o
                 ON a.uid=o.flash_activity_uid WHERE a.reserved<>coalesce(o.reserved,0) OR a.sold<>coalesce(o.sold,0))
        """)).scalar_one()
        connections = (await conn.exec_driver_sql('SELECT numbackends FROM pg_stat_database WHERE datname=current_database()')).scalar_one()
        active = (await conn.exec_driver_sql("""
            SELECT uid,generation FROM flash_activities WHERE status='ACTIVE' AND admission_mode='REDIS' LIMIT 101
        """)).all()
    for state in STATES:
        BACKLOG.labels(state).set(states.get(state, 0))
    OLDEST.set(float(age))
    INVENTORY.set(drift)
    PG.set(connections)
    return active


async def stream_counts(critical, active):
    if active is None or len(active) > 100:
        return math.nan, math.nan
    pending, unread = 0, 0
    for uid, generation in active:
        try:
            groups = await critical.xinfo_groups(SaleKeys(uid, generation).stream)
        except ResponseError:
            return math.nan, math.nan
        group = next((g for g in groups if g['name'] == GROUP), None)
        if group is None:
            return math.nan, math.nan
        pending += group['pending']
        unread += group['lag'] if group['lag'] is not None else math.nan
    return pending, unread


async def refresh(critical, cache):
    active = None
    try:
        active = await pg_snapshot()
        DEP.labels('postgres').set(1)
    except (SQLAlchemyError, OSError, TimeoutError) as error:
        DEP.labels('postgres').set(0)
        for state in STATES:
            BACKLOG.labels(state).set(math.nan)
        for metric in (OLDEST, INVENTORY, PG):
            metric.set(math.nan)
        emit('observer.unavailable', dependency='postgres', error=type(error).__name__)
    try:
        async with asyncio.timeout(1):
            DEP.labels('redis_cache').set(int(await cache.ping()))
    except (RedisError, OSError, TimeoutError):
        DEP.labels('redis_cache').set(0)
    try:
        async with asyncio.timeout(2):
            DEP.labels('redis_critical').set(int(await critical.ping()))
            queue = f'{Config.REDIS_KEY_PREFIX}celery'
            async with critical.pipeline(transaction=False) as pipe:
                for suffix in ('', '\x06\x163', '\x06\x166', '\x06\x169'):
                    pipe.llen(queue + suffix)
                QUEUE.set(sum(await pipe.execute()))
            pending, unread = await stream_counts(critical, active)
            STREAM_STATE.labels('pending').set(pending)
            STREAM_STATE.labels('unread').set(unread)
    except (RedisError, OSError, TimeoutError):
        DEP.labels('redis_critical').set(0)
        QUEUE.set(math.nan)
        for kind in ('pending', 'unread'):
            STREAM_STATE.labels(kind).set(math.nan)


async def main():
    stop = shutdown_event()
    start_http_server(Config.METRICS_PORT or 9101)
    try:
        async with Redis.from_url(Config.REDIS_URL, decode_responses=True) as critical:
            async with Redis.from_url(Config.cache_redis_url) as cache:
                while not stop.is_set():
                    await refresh(critical, cache)
                    await wait_or_stop(stop, 3)
    finally:
        await async_engine.dispose()


if __name__ == '__main__':
    asyncio.run(main())
