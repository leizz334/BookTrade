"""Arrange only the ten existing isolated demo sales; never reseed or reset inventory.

Only READY sales without request evidence receive a display window. Activation,
closure, sold-out purchases and payments use the ordinary application services.
Replays preserve active/closed windows, generations, requests and orders.
"""
import argparse
import asyncio
from datetime import timedelta
import json
from uuid import UUID

from sqlalchemy import func, text
from sqlalchemy.ext.asyncio import async_sessionmaker
from sqlmodel import select
from sqlmodel.ext.asyncio.session import AsyncSession

from scripts.seed_demo import demo_uid
from src.config import Config
from src.db.main import async_engine
from src.db.models import FlashActivity, FlashRequest, Listing, Order, User
from src.flash_sales.admission import activate, submit
from src.flash_sales.maintenance import differences, maintain
from src.flash_sales.results import lookup
from src.flash_sales.runtime import GROUP, SaleKeys, isolated_mode, redis_client
from src.flash_sales.schemas import FlashPurchase
from src.orders.schemas import SimulatedPaymentModel
from src.orders.service import OrderService

Sessions = async_sessionmaker(async_engine, class_=AsyncSession, expire_on_commit=False)
IDS = [demo_uid(f'flash-activity:{i}') for i in range(10)]


async def verify(session):
    if not Config.FLASH_SALE_DEMO_MODE or Config.FLASH_SALE_TEST_MODE or not isolated_mode():
        raise RuntimeError('Requires the exact isolated demo gate; no changes made.')
    actual = (await session.exec(text(
        'SELECT current_database(), current_user, rolsuper OR rolcreatedb OR rolcreaterole OR rolbypassrls '
        'FROM pg_roles WHERE rolname=current_user'
    ))).one()
    if tuple(actual) != ('booktrade_demo', 'booktrade_demo', False):
        raise RuntimeError('Unexpected actual SQL identity/privileges; no changes made.')
    count = (await session.exec(select(func.count()).select_from(FlashActivity).where(FlashActivity.uid.in_(IDS)))).one()
    if count != 10:
        raise RuntimeError('Expected all ten existing demo activities; do not initialize them here.')


async def arrange():
    async with Sessions.begin() as session:
        await verify(session)
        await session.exec(text('SELECT pg_advisory_xact_lock(872004210192)'))
        now = (await session.exec(select(func.clock_timestamp()))).one()
        for index, uid in enumerate(IDS):
            activity = await session.get(FlashActivity, uid, with_for_update=True)
            if activity.status != 'READY':
                continue
            evidence = (await session.exec(select(FlashRequest.uid).where(FlashRequest.activity_uid == uid).limit(1))).first()
            orders = (await session.exec(select(Order.uid).where(Order.flash_activity_uid == uid).limit(1))).first()
            if evidence or orders or (activity.available, activity.reserved, activity.sold, activity.returned) != (2, 0, 0, 0):
                raise RuntimeError('READY activity has request/stock evidence; refusing to reschedule.')
            if index == 7:
                activity.starts_at, activity.ends_at = now - timedelta(hours=2), now - timedelta(hours=1)
            elif index in (4, 5, 6):
                activity.starts_at = now + (timedelta(minutes=30), timedelta(hours=2), timedelta(days=1))[index - 4]
                activity.ends_at = activity.starts_at + timedelta(days=7)
            else:
                activity.starts_at, activity.ends_at = now - timedelta(minutes=5), now + timedelta(days=7)

    async with redis_client() as redis:
        for index, uid in enumerate(IDS):
            async with Sessions() as session:
                activity = await session.get(FlashActivity, uid)
                listing = await session.get(Listing, activity.listing_uid)
                seller = await session.get(User, listing.seller_uid)
                if index == 7:
                    await maintain(session, redis, uid, seller, close=True)
                elif activity.status == 'READY':
                    await activate(session, redis, uid, seller)
        # Real sold-out examples: four buyers, four durable Stream orders/payments.
        # The independently running consumer must create the actual orders.
        for index in (8, 9):
            for buyer_index in range(2):
                async with Sessions() as session:
                    activity = await session.get(FlashActivity, IDS[index])
                    buyer = await session.get(User, demo_uid(f'user:{40 + (index - 8) * 2 + buyer_index}'))
                    activity_uid = activity.uid
                    session.expunge(buyer)  # submit/lookup release read transactions with rollback.
                    reply = await submit(session, redis, activity_uid, buyer,
                                         f'demo-sold-out-v1-{buyer_index}',
                                         FlashPurchase(expected_price_cents=activity.price_cents), activity.generation)
                    if reply.status == 'FAILED':
                        raise RuntimeError(f'Sold-out demonstration admission failed: {reply.failure_code}')
                    request_uid = UUID(reply.request_id.split('.')[1])
                    for _ in range(120):
                        await session.rollback()
                        result = await lookup(session, redis, activity_uid, request_uid, buyer)
                        if result.status == 'SUCCEEDED' and result.order_uid:
                            break
                        if result.status == 'FAILED':
                            raise RuntimeError(f'Sold-out demonstration failed: {result.failure_code}')
                        await asyncio.sleep(.25)
                    else:
                        raise RuntimeError('Consumer did not confirm within 30s. Preserve requests and investigate.')
                    order = await OrderService().get_order(result.order_uid, session, actor=buyer)
                    if order.buyer_uid != buyer.uid or order.flash_activity_uid != activity_uid:
                        raise RuntimeError('Unexpected demo order ownership')
                    await OrderService().confirm_payment(SimulatedPaymentModel(
                        order_uid=order.uid, txn_id=f'flash-demo-{order.uid}', amount_cents=order.item.total_cents,
                    ), session)


async def report():
    async with Sessions() as session, redis_client() as redis:
        await verify(session)
        rows = []
        for index, uid in enumerate(IDS):
            activity = await session.get(FlashActivity, uid)
            delta = {key: int(value) for key, value in (await differences(session, uid)).items()}
            if any(delta.values()):
                raise RuntimeError(f'Inventory reconciliation failed: {uid}: {delta}')
            transport = {}
            if activity.status == 'ACTIVE':
                keys = SaleKeys(uid, activity.generation)
                ledger_stock = await redis.hget(keys.ledger, 'stock')
                groups = await redis.xinfo_groups(keys.stream)
                group = next(group for group in groups if group['name'] == GROUP)
                transport = dict(ledger_stock=int(ledger_stock), stock_difference=int(ledger_stock) - activity.available,
                                 pending=group['pending'], lag=group['lag'])
                if any(transport[key] for key in ('stock_difference', 'pending', 'lag')):
                    raise RuntimeError(f'Activity not quiescent/reconciled yet: {uid}: {transport}')
            rows.append(dict(index=index, uid=str(uid), status=activity.status, starts_at=activity.starts_at.isoformat(),
                             ends_at=activity.ends_at.isoformat(), available=activity.available, quota=activity.quota,
                             reserved=activity.reserved, sold=activity.sold, returned=activity.returned, differences=delta, transport=transport))
        duplicates = (await session.exec(text(
            'SELECT count(*) FROM (SELECT flash_activity_uid,buyer_uid FROM orders '
            'WHERE flash_activity_uid IS NOT NULL GROUP BY 1,2 HAVING count(*)>1) x'
        ))).one()[0]
        if duplicates:
            raise RuntimeError('Duplicate flash buyer orders found')
        print(json.dumps(dict(database='booktrade_demo', passed=True, duplicate_buyer_orders=duplicates, activities=rows)))


async def main(action):
    try:
        if action == 'prepare':
            await arrange()
        await report()
    finally:
        await async_engine.dispose()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=('prepare', 'check'))
    asyncio.run(main(parser.parse_args().action))
