"""Idempotent stock reservation ledger, cancel tombstone, async commit/release & conservation audit.

V2 Contract guarantees enforced inside inventory_db:
1. Per-reservation_id PostgreSQL transaction-scoped advisory lock serializes concurrent reserve,
   commit, and release/tombstone operations targeting the SAME reservation_id with zero contention
   on unrelated orders.
2. Inventory NEVER expires RESERVED stock on its own; only Order's CommitReservation /
   ReleaseReservation commands transition RESERVED -> COMMITTED or RELEASED.
3. Cancel arriving before reserve inserts a RELEASED cancel_tombstone=True row so any late
   reserve RPC is rejected without locking stock.
4. Repeated reserve / commit / release calls are strictly idempotent; conflicting state transitions
   (commit after RELEASED, release after COMMITTED) raise PermanentMessageError -> DLQ + alert.
"""

from __future__ import annotations

from datetime import timedelta
from typing import Any
from uuid import UUID, uuid5

from sqlalchemy import func, select, text, update
from sqlalchemy.ext.asyncio import AsyncSession

from bt_common.messaging import (
    ROUTING_COMMIT_RESERVATION,
    ROUTING_RELEASE_RESERVATION,
    ROUTING_RESERVATION_COMMITTED,
    ROUTING_RESERVATION_RELEASED,
    MessageEnvelope,
    PermanentMessageError,
    enqueue_rabbitmq_event,
)
from bt_common.telemetry import emit

from .models import (
    BookCatalogProjection,
    FlashActivityStatus,
    InventoryFlashActivity,
    InventoryListing,
    InventoryOutboxEvent,
    InventoryReservation,
    ListingStatus,
    ReservationStatus,
)
from .outbox import RETURN_FLASH_STOCK, enqueue_local
from .schemas import ReservationSnapshotModel, ReserveStockRequest

NIL_UUID = UUID("00000000-0000-0000-0000-000000000000")
RESERVATION_UUID_NAMESPACE = UUID("8b7f5a3e-6b90-4a93-95c8-64b0f62d50f1")


def reservation_id_for_order(order_uid: UUID) -> UUID:
    """Deterministic reservation_id bound to order_uid (identical across Inventory, Order & migrations)."""
    return uuid5(RESERVATION_UUID_NAMESPACE, f"reserve:{order_uid}")

REJECTION_HTTP_STATUS: dict[str, int] = {
    "LISTING_NOT_FOUND": 404,
    "SELF_PURCHASE": 403,
    "LISTING_INACTIVE": 409,
    "INSUFFICIENT_STOCK": 409,
    "RESERVATION_CANCELLED": 409,
    "RESERVATION_PARAM_MISMATCH": 409,
    "ORDER_UID_CONFLICT": 409,
}


class ReservationRejectedError(Exception):
    def __init__(self, failure_code: str, *, status_code: int | None = None, detail: str | None = None) -> None:
        self.failure_code = failure_code
        self.status_code = status_code or REJECTION_HTTP_STATUS.get(failure_code, 409)
        self.detail = detail or failure_code
        super().__init__(self.detail)


def _snapshot_from_row(row: InventoryReservation) -> ReservationSnapshotModel:
    return ReservationSnapshotModel(
        reservation_id=row.reservation_id,
        order_uid=row.order_uid,
        buyer_uid=row.buyer_uid,
        listing_uid=row.listing_uid,
        activity_uid=row.activity_uid,
        generation=row.generation,
        quantity=row.quantity,
        unit_price_cents=row.unit_price_cents,
        total_cents=int(row.unit_price_cents) * int(row.quantity),
        book_uid=row.book_uid,
        seller_uid=row.seller_uid,
        book_title=row.book_title,
        status=ReservationStatus(row.status),
        cancel_tombstone=bool(row.cancel_tombstone),
        failure_code=row.failure_code,
        created_at=row.created_at,
        updated_at=row.updated_at,
        settled_at=row.settled_at,
    )


async def _lock_reservation_key(session: AsyncSession, reservation_id: UUID) -> None:
    """Serialize all concurrent operations for the exact same reservation_id inside this TX."""
    await session.execute(
        text("SELECT pg_advisory_xact_lock(hashtextextended(:rid, 0))"),
        {"rid": str(reservation_id)},
    )


async def reserve_stock(session: AsyncSession, req: ReserveStockRequest) -> ReservationSnapshotModel:
    """Synchronous idempotent ordinary stock reservation RPC (single inventory_db TX)."""
    await _lock_reservation_key(session, req.reservation_id)

    existing = (
        await session.execute(
            select(InventoryReservation)
            .where(InventoryReservation.reservation_id == req.reservation_id)
            .with_for_update()
        )
    ).scalar_one_or_none()
    if existing is not None:
        if (
            existing.order_uid != req.order_uid
            or existing.buyer_uid != req.buyer_uid
            or existing.listing_uid != req.listing_uid
            or existing.quantity != req.quantity
        ):
            await session.rollback()
            raise ReservationRejectedError("RESERVATION_PARAM_MISMATCH", status_code=409)
        if existing.status in (ReservationStatus.RESERVED, ReservationStatus.COMMITTED):
            await session.commit()
            emit("inventory.reservation.replay", service="inventory", reservation_id=req.reservation_id)
            return _snapshot_from_row(existing)
        if existing.status == ReservationStatus.RELEASED:
            await session.commit()
            emit(
                "inventory.reservation.blocked_by_tombstone",
                service="inventory",
                reservation_id=req.reservation_id,
                order_id=req.order_uid,
                cancel_tombstone=existing.cancel_tombstone,
            )
            raise ReservationRejectedError("RESERVATION_CANCELLED", status_code=409)
        code = existing.failure_code or "INSUFFICIENT_STOCK"
        await session.commit()
        raise ReservationRejectedError(code)

    other_order = (
        await session.execute(
            select(InventoryReservation.reservation_id).where(InventoryReservation.order_uid == req.order_uid)
        )
    ).scalar_one_or_none()
    if other_order is not None:
        await session.rollback()
        raise ReservationRejectedError("ORDER_UID_CONFLICT", status_code=409)

    listings = InventoryListing.__table__.c
    books = BookCatalogProjection.__table__.c
    reserve_stmt = (
        update(InventoryListing.__table__)
        .where(
            listings.uid == req.listing_uid,
            listings.book_uid == books.book_uid,
            listings.status == ListingStatus.ACTIVE,
            listings.seller_uid != req.buyer_uid,
            listings.stock >= req.quantity,
            books.deletion_barrier.is_(False),
            books.deleted_at.is_(None),
        )
        .values(
            stock=listings.stock - req.quantity,
            reserved_stock=listings.reserved_stock + req.quantity,
            update_at=func.clock_timestamp(),
        )
        .returning(listings.book_uid, listings.seller_uid, listings.price_cents, books.title)
    )
    snap = (await session.execute(reserve_stmt)).one_or_none()
    now = (await session.execute(select(func.clock_timestamp()))).scalar_one()

    if snap is None:
        listing = (
            await session.execute(
                select(InventoryListing.seller_uid, InventoryListing.status, InventoryListing.book_uid).where(
                    InventoryListing.uid == req.listing_uid
                )
            )
        ).one_or_none()
        if listing is None:
            failure_code = "LISTING_NOT_FOUND"
        elif listing.seller_uid == req.buyer_uid:
            failure_code = "SELF_PURCHASE"
        elif listing.status != ListingStatus.ACTIVE:
            failure_code = "LISTING_INACTIVE"
        else:
            book_active = (
                await session.execute(
                    select(BookCatalogProjection.book_uid).where(
                        BookCatalogProjection.book_uid == listing.book_uid,
                        BookCatalogProjection.deletion_barrier.is_(False),
                        BookCatalogProjection.deleted_at.is_(None),
                    )
                )
            ).scalar_one_or_none()
            failure_code = "LISTING_NOT_FOUND" if book_active is None else "INSUFFICIENT_STOCK"

        rejected = InventoryReservation(
            reservation_id=req.reservation_id,
            order_uid=req.order_uid,
            buyer_uid=req.buyer_uid,
            listing_uid=req.listing_uid,
            quantity=req.quantity,
            unit_price_cents=0,
            book_uid=listing.book_uid if listing is not None else NIL_UUID,
            seller_uid=listing.seller_uid if listing is not None else NIL_UUID,
            book_title="",
            status=ReservationStatus.REJECTED,
            cancel_tombstone=False,
            failure_code=failure_code,
            created_at=now,
            updated_at=now,
            settled_at=now,
        )
        session.add(rejected)
        await session.commit()
        emit(
            "inventory.reservation.rejected",
            service="inventory",
            reservation_id=req.reservation_id,
            order_id=req.order_uid,
            failure_code=failure_code,
        )
        raise ReservationRejectedError(failure_code)

    row = InventoryReservation(
        reservation_id=req.reservation_id,
        order_uid=req.order_uid,
        buyer_uid=req.buyer_uid,
        listing_uid=req.listing_uid,
        quantity=req.quantity,
        unit_price_cents=int(snap.price_cents),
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
    session.add(row)
    await session.commit()
    emit(
        "inventory.reservation.reserved",
        service="inventory",
        reservation_id=req.reservation_id,
        order_id=req.order_uid,
        listing_id=req.listing_uid,
        quantity=req.quantity,
    )
    return _snapshot_from_row(row)


async def get_reservation(session: AsyncSession, reservation_id: UUID) -> ReservationSnapshotModel | None:
    row = await session.get(InventoryReservation, reservation_id)
    if row is None:
        return None
    return _snapshot_from_row(row)


async def commit_reservation(
    session: AsyncSession,
    *,
    reservation_id: UUID,
    order_uid: UUID,
    txn_id: str,
    correlation_id: UUID | None = None,
    causation_id: UUID | None = None,
) -> ReservationSnapshotModel:
    """Idempotent RESERVED -> COMMITTED settlement inside caller's TX (e.g. Inbox TX)."""
    await _lock_reservation_key(session, reservation_id)

    row = (
        await session.execute(
            select(InventoryReservation)
            .where(InventoryReservation.reservation_id == reservation_id)
            .with_for_update()
        )
    ).scalar_one_or_none()
    if row is None:
        raise PermanentMessageError(f"Reservation {reservation_id} not found for commit")
    if row.order_uid != order_uid:
        raise PermanentMessageError(f"Reservation {reservation_id} order_uid mismatch")

    if row.status == ReservationStatus.COMMITTED:
        enqueue_rabbitmq_event(
            session,
            InventoryOutboxEvent,
            routing_key=ROUTING_RESERVATION_COMMITTED,
            event_type=ROUTING_RESERVATION_COMMITTED,
            producer="inventory",
            aggregate_id=row.order_uid,
            kind="REPLY",
            correlation_id=correlation_id,
            causation_id=causation_id,
            payload={
                "reservation_id": str(row.reservation_id),
                "order_uid": str(row.order_uid),
                "txn_id": txn_id,
                "status": ReservationStatus.COMMITTED,
            },
        )
        return _snapshot_from_row(row)

    if row.status != ReservationStatus.RESERVED:
        raise PermanentMessageError(f"Cannot commit reservation {reservation_id} from status {row.status}")

    now = (await session.execute(select(func.clock_timestamp()))).scalar_one()
    listings = InventoryListing.__table__.c

    if row.activity_uid is None:
        updated = (
            await session.execute(
                update(InventoryListing.__table__)
                .where(listings.uid == row.listing_uid, listings.reserved_stock >= row.quantity)
                .values(reserved_stock=listings.reserved_stock - row.quantity, update_at=now)
                .returning(listings.uid)
            )
        ).scalar_one_or_none()
        if updated is None:
            raise PermanentMessageError(f"Listing {row.listing_uid} reserved_stock invariant mismatch on commit")
    else:
        fa = InventoryFlashActivity.__table__.c
        act_ok = (
            await session.execute(
                update(InventoryFlashActivity.__table__)
                .where(fa.uid == row.activity_uid, fa.reserved >= row.quantity)
                .values(reserved=fa.reserved - row.quantity, sold=fa.sold + row.quantity)
                .returning(fa.uid)
            )
        ).scalar_one_or_none()
        list_ok = (
            await session.execute(
                update(InventoryListing.__table__)
                .where(listings.uid == row.listing_uid, listings.flash_stock >= row.quantity)
                .values(flash_stock=listings.flash_stock - row.quantity, update_at=now)
                .returning(listings.uid)
            )
        ).scalar_one_or_none()
        if act_ok is None or list_ok is None:
            raise PermanentMessageError(f"Flash activity {row.activity_uid} inventory mismatch on commit")

    row.status = ReservationStatus.COMMITTED
    row.updated_at = now
    row.settled_at = now

    enqueue_rabbitmq_event(
        session,
        InventoryOutboxEvent,
        routing_key=ROUTING_RESERVATION_COMMITTED,
        event_type=ROUTING_RESERVATION_COMMITTED,
        producer="inventory",
        aggregate_id=row.order_uid,
        kind="REPLY",
        correlation_id=correlation_id,
        causation_id=causation_id,
        payload={
            "reservation_id": str(row.reservation_id),
            "order_uid": str(row.order_uid),
            "txn_id": txn_id,
            "status": ReservationStatus.COMMITTED,
        },
    )
    emit(
        "inventory.reservation.committed",
        service="inventory",
        reservation_id=row.reservation_id,
        order_id=row.order_uid,
        txn_id=txn_id,
    )
    return _snapshot_from_row(row)


async def release_reservation(
    session: AsyncSession,
    *,
    reservation_id: UUID,
    order_uid: UUID,
    buyer_uid: UUID,
    listing_uid: UUID,
    quantity: int,
    reason: str,
    activity_uid: UUID | None = None,
    correlation_id: UUID | None = None,
    causation_id: UUID | None = None,
) -> ReservationSnapshotModel:
    """Idempotent RESERVED -> RELEASED or cancel-tombstone creation inside caller's TX (e.g. Inbox TX)."""
    await _lock_reservation_key(session, reservation_id)

    row = (
        await session.execute(
            select(InventoryReservation)
            .where(InventoryReservation.reservation_id == reservation_id)
            .with_for_update()
        )
    ).scalar_one_or_none()
    now = (await session.execute(select(func.clock_timestamp()))).scalar_one()

    if row is None:
        # Cancel arrived BEFORE reservation: persist cancel_tombstone so late reserve RPC is blocked!
        safe_activity_uid = (
            activity_uid
            if (activity_uid is not None and await session.get(InventoryFlashActivity, activity_uid) is not None)
            else None
        )
        row = InventoryReservation(
            reservation_id=reservation_id,
            order_uid=order_uid,
            buyer_uid=buyer_uid,
            listing_uid=listing_uid,
            activity_uid=safe_activity_uid,
            quantity=quantity,
            unit_price_cents=0,
            book_uid=NIL_UUID,
            seller_uid=NIL_UUID,
            book_title="",
            status=ReservationStatus.RELEASED,
            cancel_tombstone=True,
            failure_code=None,
            created_at=now,
            updated_at=now,
            settled_at=now,
        )
        session.add(row)
        enqueue_rabbitmq_event(
            session,
            InventoryOutboxEvent,
            routing_key=ROUTING_RESERVATION_RELEASED,
            event_type=ROUTING_RESERVATION_RELEASED,
            producer="inventory",
            aggregate_id=order_uid,
            kind="REPLY",
            correlation_id=correlation_id,
            causation_id=causation_id,
            payload={
                "reservation_id": str(reservation_id),
                "order_uid": str(order_uid),
                "reason": reason,
                "status": ReservationStatus.RELEASED,
                "cancel_tombstone": True,
            },
        )
        emit(
            "inventory.reservation.tombstone_created",
            service="inventory",
            reservation_id=reservation_id,
            order_id=order_uid,
            reason=reason,
        )
        return _snapshot_from_row(row)

    if row.order_uid != order_uid:
        raise PermanentMessageError(f"Reservation {reservation_id} order_uid mismatch on release")

    if row.status == ReservationStatus.RELEASED:
        enqueue_rabbitmq_event(
            session,
            InventoryOutboxEvent,
            routing_key=ROUTING_RESERVATION_RELEASED,
            event_type=ROUTING_RESERVATION_RELEASED,
            producer="inventory",
            aggregate_id=row.order_uid,
            kind="REPLY",
            correlation_id=correlation_id,
            causation_id=causation_id,
            payload={
                "reservation_id": str(row.reservation_id),
                "order_uid": str(row.order_uid),
                "reason": reason,
                "status": ReservationStatus.RELEASED,
                "cancel_tombstone": bool(row.cancel_tombstone),
            },
        )
        return _snapshot_from_row(row)

    if row.status == ReservationStatus.REJECTED:
        row.cancel_tombstone = True
        row.updated_at = now
        enqueue_rabbitmq_event(
            session,
            InventoryOutboxEvent,
            routing_key=ROUTING_RESERVATION_RELEASED,
            event_type=ROUTING_RESERVATION_RELEASED,
            producer="inventory",
            aggregate_id=row.order_uid,
            kind="REPLY",
            correlation_id=correlation_id,
            causation_id=causation_id,
            payload={
                "reservation_id": str(row.reservation_id),
                "order_uid": str(row.order_uid),
                "reason": reason,
                "status": ReservationStatus.RELEASED,
                "cancel_tombstone": True,
            },
        )
        return _snapshot_from_row(row)

    if row.status == ReservationStatus.COMMITTED:
        raise PermanentMessageError(f"Cannot release already COMMITTED reservation {reservation_id}")

    # row.status == RESERVED -> return stock atomically ONCE.
    listings = InventoryListing.__table__.c
    if row.activity_uid is None:
        updated = (
            await session.execute(
                update(InventoryListing.__table__)
                .where(listings.uid == row.listing_uid, listings.reserved_stock >= row.quantity)
                .values(
                    reserved_stock=listings.reserved_stock - row.quantity,
                    stock=listings.stock + row.quantity,
                    update_at=now,
                )
                .returning(listings.uid)
            )
        ).scalar_one_or_none()
        if updated is None:
            raise PermanentMessageError(f"Listing {row.listing_uid} reserved_stock mismatch on release")
    else:
        activity = (
            await session.execute(
                select(InventoryFlashActivity)
                .where(InventoryFlashActivity.uid == row.activity_uid)
                .with_for_update()
            )
        ).scalar_one_or_none()
        if activity is None or activity.reserved < row.quantity:
            raise PermanentMessageError(f"Flash activity {row.activity_uid} reserved mismatch on release")
        activity.reserved -= row.quantity
        if activity.status in (FlashActivityStatus.CLOSING, FlashActivityStatus.CLOSED):
            activity.returned += row.quantity
            list_ok = (
                await session.execute(
                    update(InventoryListing.__table__)
                    .where(listings.uid == row.listing_uid, listings.flash_stock >= row.quantity)
                    .values(
                        flash_stock=listings.flash_stock - row.quantity,
                        stock=listings.stock + row.quantity,
                        update_at=now,
                    )
                    .returning(listings.uid)
                )
            ).scalar_one_or_none()
            if list_ok is None:
                raise PermanentMessageError(f"Listing {row.listing_uid} flash_stock mismatch on release")
        else:
            activity.available += row.quantity
            if activity.status == FlashActivityStatus.ACTIVE and activity.admission_mode == "REDIS":
                enqueue_local(
                    session,
                    RETURN_FLASH_STOCK,
                    {
                        "activity_uid": str(activity.uid),
                        "generation": int(activity.generation),
                        "order_uid": str(row.order_uid),
                        "quantity": int(row.quantity),
                    },
                )

    row.status = ReservationStatus.RELEASED
    row.updated_at = now
    row.settled_at = now

    enqueue_rabbitmq_event(
        session,
        InventoryOutboxEvent,
        routing_key=ROUTING_RESERVATION_RELEASED,
        event_type=ROUTING_RESERVATION_RELEASED,
        producer="inventory",
        aggregate_id=row.order_uid,
        kind="REPLY",
        correlation_id=correlation_id,
        causation_id=causation_id,
        payload={
            "reservation_id": str(row.reservation_id),
            "order_uid": str(row.order_uid),
            "reason": reason,
            "status": ReservationStatus.RELEASED,
            "cancel_tombstone": False,
        },
    )
    emit(
        "inventory.reservation.released",
        service="inventory",
        reservation_id=row.reservation_id,
        order_id=row.order_uid,
        reason=reason,
    )
    return _snapshot_from_row(row)


async def handle_inventory_command(session: AsyncSession, envelope: MessageEnvelope) -> None:
    """Transactional Inbox handler for bt3.inventory.commands."""
    payload = envelope.payload
    if envelope.type == ROUTING_COMMIT_RESERVATION:
        try:
            reservation_id = UUID(str(payload["reservation_id"]))
            order_uid = UUID(str(payload["order_uid"]))
            txn_id = str(payload["txn_id"])
        except (KeyError, ValueError, TypeError) as err:
            raise PermanentMessageError(f"Invalid commit_reservation payload: {err}") from err
        await commit_reservation(
            session,
            reservation_id=reservation_id,
            order_uid=order_uid,
            txn_id=txn_id,
            correlation_id=envelope.correlation_id,
            causation_id=envelope.message_id,
        )
        return

    if envelope.type == ROUTING_RELEASE_RESERVATION:
        try:
            reservation_id = UUID(str(payload["reservation_id"]))
            order_uid = UUID(str(payload["order_uid"]))
            buyer_uid = UUID(str(payload["buyer_uid"]))
            listing_uid = UUID(str(payload["listing_uid"]))
            quantity = int(payload["quantity"])
            reason = str(payload.get("reason") or "order_cancelled")
            activity_raw = payload.get("flash_activity_uid")
            activity_uid = UUID(str(activity_raw)) if activity_raw else None
        except (KeyError, ValueError, TypeError) as err:
            raise PermanentMessageError(f"Invalid release_reservation payload: {err}") from err
        await release_reservation(
            session,
            reservation_id=reservation_id,
            order_uid=order_uid,
            buyer_uid=buyer_uid,
            listing_uid=listing_uid,
            quantity=quantity,
            reason=reason,
            activity_uid=activity_uid,
            correlation_id=envelope.correlation_id,
            causation_id=envelope.message_id,
        )
        return

    raise PermanentMessageError(f"Unsupported inventory command type: {envelope.type}")


async def list_stale_reservations(
    session: AsyncSession,
    *,
    older_than_seconds: int = 1200,
    limit: int = 100,
) -> list[dict[str, Any]]:
    cutoff = func.clock_timestamp() - timedelta(seconds=older_than_seconds)
    rows = (
        await session.execute(
            select(InventoryReservation)
            .where(
                InventoryReservation.status == ReservationStatus.RESERVED,
                InventoryReservation.created_at <= cutoff,
            )
            .order_by(InventoryReservation.created_at.asc(), InventoryReservation.reservation_id.asc())
            .limit(limit)
        )
    ).scalars().all()
    return [
        {
            "reservation_id": str(r.reservation_id),
            "order_uid": str(r.order_uid),
            "listing_uid": str(r.listing_uid),
            "quantity": int(r.quantity),
            "created_at": r.created_at.isoformat(),
        }
        for r in rows
    ]


async def reconcile_inventory(
    session: AsyncSession,
    *,
    stale_threshold_seconds: int = 1200,
) -> dict[str, Any]:
    """Audit inventory_db conservation equations and detect stale un-settled RESERVED rows."""
    flash_balance = int(
        (
            await session.execute(
                text(
                    "SELECT count(*) FROM flash_activities "
                    "WHERE quota <> (available + reserved + sold + returned) "
                    "OR (status = 'CLOSED' AND available <> 0)"
                )
            )
        ).scalar_one()
    )
    listing_flash_diff = int(
        (
            await session.execute(
                text(
                    "SELECT count(*) FROM listings l "
                    "LEFT JOIN (SELECT listing_uid, COALESCE(SUM(available + reserved), 0) AS active_flash "
                    "           FROM flash_activities GROUP BY listing_uid) fa ON fa.listing_uid = l.uid "
                    "WHERE l.flash_stock <> COALESCE(fa.active_flash, 0)"
                )
            )
        ).scalar_one()
    )
    listing_reserved_diff = int(
        (
            await session.execute(
                text(
                    "SELECT count(*) FROM listings l "
                    "LEFT JOIN (SELECT listing_uid, COALESCE(SUM(quantity), 0) AS ledger_reserved "
                    "           FROM inventory_reservations "
                    "           WHERE activity_uid IS NULL AND status = 'RESERVED' "
                    "           GROUP BY listing_uid) r ON r.listing_uid = l.uid "
                    "WHERE l.reserved_stock <> COALESCE(r.ledger_reserved, 0)"
                )
            )
        ).scalar_one()
    )
    flash_reserved_diff = int(
        (
            await session.execute(
                text(
                    "SELECT count(*) FROM flash_activities fa "
                    "LEFT JOIN (SELECT activity_uid, COALESCE(SUM(quantity), 0) AS ledger_reserved "
                    "           FROM inventory_reservations "
                    "           WHERE activity_uid IS NOT NULL AND status = 'RESERVED' "
                    "           GROUP BY activity_uid) r ON r.activity_uid = fa.uid "
                    "WHERE fa.reserved <> COALESCE(r.ledger_reserved, 0)"
                )
            )
        ).scalar_one()
    )
    negative_stock = int(
        (
            await session.execute(
                text("SELECT count(*) FROM listings WHERE stock < 0 OR reserved_stock < 0 OR flash_stock < 0")
            )
        ).scalar_one()
    )
    counts_rows = (
        await session.execute(
            select(InventoryReservation.status, func.count()).group_by(InventoryReservation.status)
        )
    ).all()
    counts = {str(status): int(cnt) for status, cnt in counts_rows}
    processing_flash = int(
        (await session.execute(text("SELECT count(*) FROM flash_requests WHERE status = 'PROCESSING'"))).scalar_one()
    )
    stale = await list_stale_reservations(session, older_than_seconds=stale_threshold_seconds, limit=50)

    ok = (
        flash_balance == 0
        and listing_flash_diff == 0
        and listing_reserved_diff == 0
        and flash_reserved_diff == 0
        and negative_stock == 0
    )
    return {
        "ok": ok,
        "flash_balance_violations": flash_balance,
        "listing_flash_stock_diffs": listing_flash_diff,
        "listing_reserved_stock_diffs": listing_reserved_diff,
        "flash_reserved_diffs": flash_reserved_diff,
        "negative_stock_rows": negative_stock,
        "processing_flash_requests": processing_flash,
        "reservation_counts": counts,
        "stale_reserved_count": len(stale),
        "stale_reserved_sample": stale[:10],
    }
