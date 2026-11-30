from dataclasses import dataclass
from datetime import datetime
from hashlib import sha256
from uuid import UUID, uuid5

from sqlalchemy import func, update
from sqlalchemy.orm import lazyload
from sqlmodel import select
from sqlmodel.ext.asyncio.session import AsyncSession

from src.db.models import (
    Book, FlashActivity, FlashActivityStatus, FlashRequest, FlashRequestStatus, Listing, ListingStatus, Order,
    OrderItem, OrderStatus, User,
)
from src.errors import IdempotencyConflict, InsufficientStock, ListingInactive
from src.listings.service import ListingService, listing_with_context
from src.orders.service import ORDER_TTL

from .inventory import lock_activity
from .schemas import FlashActivityCreate, FlashActivityPublicView, FlashActivityView, FlashPurchase, FlashResult


class ActivityNotFound(Exception):
    pass


class ActivityConflict(Exception):
    pass


class ActivityPaused(Exception):
    pass


@dataclass(frozen=True)
class Purchase:
    activity_uid: UUID
    buyer_uid: UUID
    uid: UUID
    request_hash: str
    generation: int
    expected_price_cents: int | None
    accepted_at: datetime
    trace_id: UUID | None = None

    @property
    def public_id(self) -> str:
        return f"{self.activity_uid}.{self.uid}"

    def matches(self, row: FlashRequest) -> bool:
        return (row.activity_uid, row.buyer_uid, row.request_hash) == (
            self.activity_uid, self.buyer_uid, self.request_hash,
        )


def operation_uid(activity: UUID, buyer: UUID, key: str) -> UUID:
    return uuid5(activity, f"{buyer}:{key}")


def fingerprint(data: FlashPurchase) -> str:
    return sha256(data.model_dump_json().encode("utf-8")).hexdigest()


def result_from_row(row: FlashRequest) -> FlashResult:
    return FlashResult(request_id=f"{row.activity_uid}.{row.uid}", status=row.status,
                       order_uid=row.order_uid, failure_code=row.failure_code)


class FlashSaleService:
    async def create(self, data: FlashActivityCreate, session: AsyncSession, *, actor: User) -> FlashActivity:
        listing = await ListingService().lock_listing_for_management(data.listing_uid, session, actor=actor)
        if listing.status != ListingStatus.ACTIVE:
            raise ListingInactive()
        now = (await session.exec(select(func.clock_timestamp()))).one()
        if data.ends_at <= now:
            raise ActivityConflict()
        table = Listing.__table__
        query = update(table).where(table.c.uid == listing.uid, table.c.stock >= data.quota).values(
            stock=table.c.stock - data.quota, flash_stock=table.c.flash_stock + data.quota,
            update_at=func.clock_timestamp(),
        )
        if (await (await session.connection()).execute(query)).rowcount != 1:
            raise InsufficientStock()
        activity = FlashActivity(**data.model_dump(), available=data.quota)
        session.add(activity)
        await session.commit()
        return activity

    async def get(self, uid: UUID, session: AsyncSession) -> FlashActivity:
        activity = await session.get(FlashActivity, uid)
        if activity is None:
            raise ActivityNotFound()
        return activity

    @staticmethod
    def public_query():
        # One statement, one clock snapshot, no eager relationship/N+1 loads.
        return (select(FlashActivity, Listing, Book, User.username, func.statement_timestamp())
                .join(Listing, Listing.uid == FlashActivity.listing_uid)
                .join(Book, Book.uid == Listing.book_uid)
                .join(User, User.uid == Listing.seller_uid)
                .options(lazyload(Book.reviews), lazyload(Book.tags)))

    @staticmethod
    def public_view(row) -> FlashActivityPublicView:
        activity, listing, book, seller, now = row
        return FlashActivityPublicView(
            **FlashActivityView.model_validate(activity).model_dump(),
            listing=listing_with_context((listing, book, seller)), server_time=now,
        )

    async def public_get(self, uid: UUID, session: AsyncSession) -> FlashActivityPublicView:
        row = (await session.exec(self.public_query().where(FlashActivity.uid == uid))).one_or_none()
        if row is None:
            raise ActivityNotFound()
        return self.public_view(row)

    async def page(self, session: AsyncSession, page: int, size: int) -> list[FlashActivityPublicView]:
        query = self.public_query().order_by(FlashActivity.starts_at.desc(), FlashActivity.uid.desc()).offset(
            (page - 1) * size,
        ).limit(size + 1)
        return [self.public_view(row) for row in (await session.exec(query)).all()]

    async def finalize(
        self, session: AsyncSession, purchase: Purchase, *, terminate: str | None = None, defer_paused: bool = False, mode: str = "REDIS",
    ) -> FlashRequest:
        """Write one terminal decision and all order/stock changes in the caller's transaction."""
        activity = await lock_activity(session, purchase.activity_uid)
        if activity is None:
            raise ActivityNotFound()
        if activity.admission_mode != mode:
            raise ActivityConflict()
        prior = await session.get(FlashRequest, purchase.uid, populate_existing=True)
        if prior is not None:
            if not purchase.matches(prior):
                raise IdempotencyConflict()
            if prior.status != FlashRequestStatus.PROCESSING:
                return prior
            if prior.generation != purchase.generation:
                raise IdempotencyConflict()
        else:
            prior = FlashRequest(uid=purchase.uid, activity_uid=purchase.activity_uid, buyer_uid=purchase.buyer_uid,
                                 request_hash=purchase.request_hash, generation=purchase.generation,
                                 status=FlashRequestStatus.PROCESSING)
            session.add(prior)
        if defer_paused and activity.status == FlashActivityStatus.PAUSED and activity.generation == purchase.generation:
            raise ActivityPaused()
        failure = terminate or await self._reserve(session, activity, purchase, prior)
        if failure:
            prior.status = FlashRequestStatus.FAILED
            prior.failure_code = failure
        await session.flush()
        return prior

    async def _reserve(
        self, session: AsyncSession, activity: FlashActivity, purchase: Purchase, row: FlashRequest,
    ) -> str | None:
        now = (await session.exec(select(func.clock_timestamp()))).one()
        if activity.generation != purchase.generation:
            return "stale_generation"
        if activity.status != FlashActivityStatus.ACTIVE or not (
            activity.starts_at <= purchase.accepted_at < activity.ends_at and activity.starts_at <= now
        ):
            return "not_open"
        if purchase.expected_price_cents not in (None, activity.price_cents):
            return "price_changed"
        query = select(Listing.seller_uid, Listing.book_uid, Book.title).join(Book, Book.uid == Listing.book_uid).where(
            Listing.uid == activity.listing_uid,
        )
        seller, book, title = (await session.exec(query)).one()
        if seller == purchase.buyer_uid:
            return "self_purchase"
        if (await session.exec(select(Order.uid).where(
            Order.flash_activity_uid == activity.uid, Order.buyer_uid == purchase.buyer_uid,
        ))).one_or_none() is not None:
            return "buyer_limit"
        table = FlashActivity.__table__
        reserve = update(table).where(table.c.uid == activity.uid, table.c.available > 0).values(
            available=table.c.available - 1, reserved=table.c.reserved + 1,
        )
        if (await (await session.connection()).execute(reserve)).rowcount != 1:
            return "sold_out"
        order = Order(uid=purchase.uid, buyer_uid=purchase.buyer_uid, flash_activity_uid=activity.uid,
                      request_hash=purchase.request_hash, status=OrderStatus.PENDING_PAYMENT,
                      created_at=now, update_at=now, expires_at=now + ORDER_TTL)
        session.add(order)
        await session.flush()
        session.add(OrderItem(order_uid=order.uid, listing_uid=activity.listing_uid, book_uid=book,
                              seller_uid=seller, book_title=title, unit_price_cents=activity.price_cents,
                              quantity=1, total_cents=activity.price_cents))
        row.status = FlashRequestStatus.SUCCEEDED
        row.order_uid = order.uid
        session.info["flash_order_committed"] = order.uid
        return None
