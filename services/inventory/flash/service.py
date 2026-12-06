"""Flash sale core service backed by inventory_db (zero cross-DB writes to order_db)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from hashlib import sha256
from uuid import UUID, uuid5

from sqlalchemy import func, select, text, update
from sqlalchemy.ext.asyncio import AsyncSession

from bt_common.auth_verify import AuthenticatedActor
from bt_common.errors import IdempotencyConflict, InsufficientStock, ListingInactive
from bt_common.messaging import ROUTING_FLASH_STOCK_RESERVED, enqueue_rabbitmq_event

from ..listings_service import ListingService, listing_with_context
from ..models import (
    BookCatalogProjection,
    FlashActivityStatus,
    FlashRequestStatus,
    InventoryFlashActivity,
    InventoryFlashRequest,
    InventoryListing,
    InventoryOutboxEvent,
    InventoryReservation,
    ListingStatus,
    ReservationStatus,
    SellerProjection,
)
from ..reservations_service import _lock_reservation_key, reservation_id_for_order
from ..schemas import FlashActivityCreate, FlashActivityPublicView, FlashActivityView, FlashPurchase, FlashResult
from .inventory import lock_activity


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
    traceparent: str | None = None

    @property
    def public_id(self) -> str:
        return f"{self.activity_uid}.{self.uid}"

    def matches(self, row: InventoryFlashRequest) -> bool:
        return (row.activity_uid, row.buyer_uid, row.request_hash) == (
            self.activity_uid,
            self.buyer_uid,
            self.request_hash,
        )


def operation_uid(activity: UUID, buyer: UUID, key: str) -> UUID:
    return uuid5(activity, f"{buyer}:{key}")


def fingerprint(data: FlashPurchase) -> str:
    return sha256(data.model_dump_json().encode("utf-8")).hexdigest()


def result_from_row(row: InventoryFlashRequest) -> FlashResult:
    return FlashResult(
        request_id=f"{row.activity_uid}.{row.uid}",
        status=FlashRequestStatus(row.status),
        order_uid=row.order_uid,
        failure_code=row.failure_code,
    )


async def buyer_has_flash_claim(
    session: AsyncSession,
    *,
    activity_uid: UUID,
    buyer_uid: UUID,
    exclude_request_uid: UUID | None = None,
) -> bool:
    """Check 1-per-buyer flash limit strictly inside inventory_db (zero cross-DB or Auth/Order RPC)."""
    req_q = select(InventoryFlashRequest.uid).where(
        InventoryFlashRequest.activity_uid == activity_uid,
        InventoryFlashRequest.buyer_uid == buyer_uid,
        InventoryFlashRequest.status.in_([FlashRequestStatus.PROCESSING, FlashRequestStatus.SUCCEEDED]),
    )
    if exclude_request_uid is not None:
        req_q = req_q.where(InventoryFlashRequest.uid != exclude_request_uid)
    if (await session.execute(req_q.limit(1))).scalar_one_or_none() is not None:
        return True

    res_q = select(InventoryReservation.reservation_id).where(
        InventoryReservation.activity_uid == activity_uid,
        InventoryReservation.buyer_uid == buyer_uid,
        InventoryReservation.status.in_([ReservationStatus.RESERVED, ReservationStatus.COMMITTED]),
    )
    if exclude_request_uid is not None:
        res_q = res_q.where(InventoryReservation.order_uid != exclude_request_uid)
    return (await session.execute(res_q.limit(1))).scalar_one_or_none() is not None


class FlashSaleService:
    async def create(
        self, data: FlashActivityCreate, session: AsyncSession, *, actor: AuthenticatedActor
    ) -> InventoryFlashActivity:
        if data.admission_mode != "REDIS":
            raise ActivityConflict()
        listing = await ListingService().lock_listing_for_management(data.listing_uid, session, actor=actor)
        if listing.status != ListingStatus.ACTIVE:
            raise ListingInactive()
        now = (await session.execute(select(func.clock_timestamp()))).scalar_one()
        if data.ends_at <= now:
            raise ActivityConflict()
        table = InventoryListing.__table__
        query = (
            update(table)
            .where(table.c.uid == listing.uid, table.c.stock >= data.quota)
            .values(
                stock=table.c.stock - data.quota,
                flash_stock=table.c.flash_stock + data.quota,
                update_at=func.clock_timestamp(),
            )
        )
        if (await (await session.connection()).execute(query)).rowcount != 1:
            raise InsufficientStock()
        activity = InventoryFlashActivity(**data.model_dump(), available=data.quota)
        session.add(activity)
        await session.commit()
        await session.refresh(activity)
        return activity

    async def get(self, uid: UUID, session: AsyncSession) -> InventoryFlashActivity:
        activity = await session.get(InventoryFlashActivity, uid)
        if activity is None:
            raise ActivityNotFound()
        return activity

    @staticmethod
    def public_query():
        """Single joined SELECT with local projections and single DB clock snapshot (zero N+1)."""
        return (
            select(
                InventoryFlashActivity,
                InventoryListing,
                BookCatalogProjection,
                SellerProjection.username,
                func.statement_timestamp(),
            )
            .join(InventoryListing, InventoryListing.uid == InventoryFlashActivity.listing_uid)
            .join(BookCatalogProjection, BookCatalogProjection.book_uid == InventoryListing.book_uid)
            .join(SellerProjection, SellerProjection.user_uid == InventoryListing.seller_uid)
        )

    @staticmethod
    def public_view(row) -> FlashActivityPublicView:
        activity, listing, book_proj, seller, now = row
        return FlashActivityPublicView(
            **FlashActivityView.model_validate(activity).model_dump(),
            listing=listing_with_context((listing, book_proj, seller)),
            server_time=now,
        )

    async def public_get(self, uid: UUID, session: AsyncSession) -> FlashActivityPublicView:
        row = (await session.execute(self.public_query().where(InventoryFlashActivity.uid == uid))).one_or_none()
        if row is None:
            raise ActivityNotFound()
        return self.public_view(row)

    async def page(self, session: AsyncSession, page: int, size: int) -> list[FlashActivityPublicView]:
        query = (
            self.public_query()
            .order_by(InventoryFlashActivity.starts_at.desc(), InventoryFlashActivity.uid.desc())
            .offset((page - 1) * size)
            .limit(size + 1)
        )
        return [self.public_view(row) for row in (await session.execute(query)).all()]

    async def reserve_flash_request(
        self,
        session: AsyncSession,
        purchase: Purchase,
        *,
        terminate: str | None = None,
        defer_paused: bool = False,
    ) -> InventoryFlashRequest:
        """Atomically persist FlashRequest(PROCESSING) + InventoryReservation(RESERVED) +
        flash.stock_reserved.v1 RABBITMQ Outbox inside a single inventory_db transaction.

        Never writes to order_db; Order creates the actual order asynchronously via RabbitMQ Inbox.
        """
        activity = await lock_activity(session, purchase.activity_uid)
        if activity is None:
            raise ActivityNotFound()
        if activity.admission_mode != "REDIS":
            raise ActivityConflict()

        res_id = reservation_id_for_order(purchase.uid)
        await session.execute(
            text("SELECT pg_advisory_xact_lock(hashtextextended(:lock_key, 0))"),
            {"lock_key": f"flash-buyer:{purchase.activity_uid}:{purchase.buyer_uid}"},
        )
        await _lock_reservation_key(session, res_id)

        prior = await session.get(InventoryFlashRequest, purchase.uid, populate_existing=True)
        if prior is not None:
            if not purchase.matches(prior):
                raise IdempotencyConflict()
            if prior.status != FlashRequestStatus.PROCESSING:
                return prior
            if prior.generation != purchase.generation:
                raise IdempotencyConflict()
            existing_res = await session.get(InventoryReservation, res_id)
            if existing_res is not None:
                # Durable reservation + Outbox already committed in a prior transaction (e.g. crash before XACK).
                return prior
            if terminate is not None:
                prior.status = FlashRequestStatus.FAILED
                prior.failure_code = terminate
                await session.flush()
                return prior
        else:
            prior = InventoryFlashRequest(
                uid=purchase.uid,
                activity_uid=purchase.activity_uid,
                buyer_uid=purchase.buyer_uid,
                request_hash=purchase.request_hash,
                generation=purchase.generation,
                status=FlashRequestStatus.PROCESSING,
            )
            session.add(prior)

        if defer_paused and activity.status == FlashActivityStatus.PAUSED and activity.generation == purchase.generation:
            raise ActivityPaused()

        if terminate is not None:
            prior.status = FlashRequestStatus.FAILED
            prior.failure_code = terminate
            await session.flush()
            return prior

        failure = await self._reserve_and_enqueue(session, activity, purchase, res_id)
        if failure:
            prior.status = FlashRequestStatus.FAILED
            prior.failure_code = failure
        await session.flush()
        return prior

    async def _reserve_and_enqueue(
        self,
        session: AsyncSession,
        activity: InventoryFlashActivity,
        purchase: Purchase,
        reservation_id: UUID,
    ) -> str | None:
        now = (await session.execute(select(func.clock_timestamp()))).scalar_one()
        if activity.generation != purchase.generation:
            return "stale_generation"
        if activity.status != FlashActivityStatus.ACTIVE or not (
            activity.starts_at <= purchase.accepted_at < activity.ends_at and activity.starts_at <= now
        ):
            return "not_open"
        if purchase.expected_price_cents not in (None, activity.price_cents):
            return "price_changed"

        query = (
            select(
                InventoryListing.seller_uid,
                InventoryListing.book_uid,
                InventoryListing.status,
                BookCatalogProjection.title,
                BookCatalogProjection.deletion_barrier,
                BookCatalogProjection.deleted_at,
            )
            .join(BookCatalogProjection, BookCatalogProjection.book_uid == InventoryListing.book_uid)
            .where(InventoryListing.uid == activity.listing_uid)
        )
        snap = (await session.execute(query)).one_or_none()
        if snap is None or snap.status != ListingStatus.ACTIVE or snap.deletion_barrier or snap.deleted_at is not None:
            return "listing_inactive"
        if snap.seller_uid == purchase.buyer_uid:
            return "self_purchase"

        if await buyer_has_flash_claim(
            session,
            activity_uid=activity.uid,
            buyer_uid=purchase.buyer_uid,
            exclude_request_uid=purchase.uid,
        ):
            return "buyer_limit"

        existing_res = await session.get(InventoryReservation, reservation_id)
        if existing_res is not None:
            if existing_res.status == ReservationStatus.RESERVED:
                return None
            return "activity_closed"

        table = InventoryFlashActivity.__table__
        reserve_stmt = (
            update(table)
            .where(table.c.uid == activity.uid, table.c.available > 0)
            .values(available=table.c.available - 1, reserved=table.c.reserved + 1)
        )
        if (await (await session.connection()).execute(reserve_stmt)).rowcount != 1:
            return "sold_out"

        reservation = InventoryReservation(
            reservation_id=reservation_id,
            order_uid=purchase.uid,
            buyer_uid=purchase.buyer_uid,
            listing_uid=activity.listing_uid,
            activity_uid=activity.uid,
            generation=purchase.generation,
            quantity=1,
            unit_price_cents=int(activity.price_cents),
            book_uid=snap.book_uid,
            seller_uid=snap.seller_uid,
            book_title=snap.title,
            status=ReservationStatus.RESERVED,
            cancel_tombstone=False,
            failure_code=None,
            created_at=now,
            updated_at=now,
            settled_at=None,
        )
        session.add(reservation)
        enqueue_rabbitmq_event(
            session,
            InventoryOutboxEvent,
            routing_key=ROUTING_FLASH_STOCK_RESERVED,
            event_type=ROUTING_FLASH_STOCK_RESERVED,
            producer="inventory",
            aggregate_id=purchase.uid,
            kind="EVENT",
            correlation_id=purchase.trace_id,
            payload={
                "request_uid": str(purchase.uid),
                "order_uid": str(purchase.uid),
                "reservation_id": str(reservation_id),
                "activity_uid": str(activity.uid),
                "generation": int(purchase.generation),
                "buyer_uid": str(purchase.buyer_uid),
                "listing_uid": str(activity.listing_uid),
                "book_uid": str(snap.book_uid),
                "seller_uid": str(snap.seller_uid),
                "book_title": snap.title,
                "unit_price_cents": int(activity.price_cents),
                "quantity": 1,
                "request_hash": purchase.request_hash,
            },
        )
        session.info["flash_stock_reserved"] = purchase.uid
        return None
