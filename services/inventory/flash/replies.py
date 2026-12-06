"""Transactional Inbox handler for Order flash replies (flash.order_created.v1 / flash.order_rejected.v1)."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
import logging
from uuid import UUID

from redis.asyncio import Redis
from redis.exceptions import RedisError
from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from bt_common.messaging import (
    ROUTING_FLASH_ORDER_CREATED,
    ROUTING_FLASH_ORDER_REJECTED,
    MessageEnvelope,
    PermanentMessageError,
)
from bt_common.telemetry import emit

from ..models import (
    FlashActivityStatus,
    FlashRequestStatus,
    InventoryFlashActivity,
    InventoryFlashRequest,
    InventoryListing,
    InventoryReservation,
    ReservationStatus,
)
from ..outbox import RETURN_FLASH_STOCK, enqueue_local
from ..reservations_service import _lock_reservation_key
from .runtime import SaleKeys

logger = logging.getLogger("booktrade.inventory.flash.replies")


async def handle_flash_order_reply(session: AsyncSession, envelope: MessageEnvelope) -> None:
    """Process Order flash creation / rejection replies atomically inside inventory_db Inbox TX."""
    payload = envelope.payload

    if envelope.type == ROUTING_FLASH_ORDER_CREATED:
        try:
            request_uid = UUID(str(payload["request_uid"]))
            order_uid = UUID(str(payload["order_uid"]))
            activity_uid = UUID(str(payload["activity_uid"]))
        except (KeyError, ValueError, TypeError) as err:
            raise PermanentMessageError(f"Invalid flash.order_created payload: {err}") from err

        req_row = (
            await session.execute(
                select(InventoryFlashRequest)
                .where(InventoryFlashRequest.uid == request_uid)
                .with_for_update()
            )
        ).scalar_one_or_none()
        if req_row is None or req_row.activity_uid != activity_uid:
            raise PermanentMessageError(f"FlashRequest {request_uid} missing or activity mismatch")

        if req_row.status == FlashRequestStatus.SUCCEEDED:
            if req_row.order_uid != order_uid:
                raise PermanentMessageError(f"FlashRequest {request_uid} linked to different order_uid")
            return
        if req_row.status == FlashRequestStatus.FAILED:
            raise PermanentMessageError(
                f"Conflict: FlashRequest {request_uid} already FAILED ({req_row.failure_code}) when Order created {order_uid}"
            )

        req_row.status = FlashRequestStatus.SUCCEEDED
        req_row.order_uid = order_uid
        req_row.failure_code = None
        await session.flush()
        emit(
            "inventory.flash.order_linked",
            service="inventory",
            flash_request_id=request_uid,
            order_id=order_uid,
            activity_id=activity_uid,
        )
        return

    if envelope.type == ROUTING_FLASH_ORDER_REJECTED:
        try:
            request_uid = UUID(str(payload["request_uid"]))
            order_uid = UUID(str(payload["order_uid"]))
            reservation_id = UUID(str(payload["reservation_id"]))
            activity_uid = UUID(str(payload["activity_uid"]))
            reason = str(payload.get("reason") or "order_rejected")[:32]
        except (KeyError, ValueError, TypeError) as err:
            raise PermanentMessageError(f"Invalid flash.order_rejected payload: {err}") from err

        await _lock_reservation_key(session, reservation_id)
        req_row = (
            await session.execute(
                select(InventoryFlashRequest)
                .where(InventoryFlashRequest.uid == request_uid)
                .with_for_update()
            )
        ).scalar_one_or_none()
        if req_row is None or req_row.activity_uid != activity_uid:
            raise PermanentMessageError(f"FlashRequest {request_uid} missing or activity mismatch on rejection")

        if req_row.status == FlashRequestStatus.FAILED:
            return
        if req_row.status == FlashRequestStatus.SUCCEEDED:
            raise PermanentMessageError(f"Conflict: cannot reject already SUCCEEDED FlashRequest {request_uid}")

        res_row = (
            await session.execute(
                select(InventoryReservation)
                .where(InventoryReservation.reservation_id == reservation_id)
                .with_for_update()
            )
        ).scalar_one_or_none()

        now = (await session.execute(select(func.clock_timestamp()))).scalar_one()
        if res_row is not None and res_row.status == ReservationStatus.RESERVED:
            activity = (
                await session.execute(
                    select(InventoryFlashActivity)
                    .where(InventoryFlashActivity.uid == activity_uid)
                    .with_for_update()
                )
            ).scalar_one_or_none()
            if activity is None or activity.reserved < res_row.quantity:
                raise PermanentMessageError(f"Flash activity {activity_uid} reserved mismatch on rejection release")
            activity.reserved -= res_row.quantity
            if activity.status in (FlashActivityStatus.CLOSING, FlashActivityStatus.CLOSED):
                activity.returned += res_row.quantity
                listings = InventoryListing.__table__.c
                list_ok = (
                    await session.execute(
                        update(InventoryListing.__table__)
                        .where(listings.uid == res_row.listing_uid, listings.flash_stock >= res_row.quantity)
                        .values(
                            flash_stock=listings.flash_stock - res_row.quantity,
                            stock=listings.stock + res_row.quantity,
                            update_at=now,
                        )
                        .returning(listings.uid)
                    )
                ).scalar_one_or_none()
                if list_ok is None:
                    raise PermanentMessageError(f"Listing {res_row.listing_uid} flash_stock mismatch on rejection")
            else:
                activity.available += res_row.quantity
                if activity.status == FlashActivityStatus.ACTIVE and activity.admission_mode == "REDIS":
                    enqueue_local(
                        session,
                        RETURN_FLASH_STOCK,
                        {
                            "activity_uid": str(activity.uid),
                            "generation": int(activity.generation),
                            "order_uid": str(order_uid),
                            "quantity": int(res_row.quantity),
                        },
                    )
            res_row.status = ReservationStatus.RELEASED
            res_row.updated_at = now
            res_row.settled_at = now

        req_row.status = FlashRequestStatus.FAILED
        req_row.order_uid = None
        req_row.failure_code = reason
        await session.flush()
        emit(
            "inventory.flash.order_rejected_compensated",
            service="inventory",
            flash_request_id=request_uid,
            order_id=order_uid,
            reservation_id=reservation_id,
            reason=reason,
        )
        return

    raise PermanentMessageError(f"Unsupported flash reply type: {envelope.type}")


def make_redis_ledger_sync_hook(redis: Redis) -> Callable[[MessageEnvelope], Awaitable[None]]:
    """Best-effort post-commit Redis ledger sync (PG remains authoritative even if Redis hiccups)."""

    async def _sync(envelope: MessageEnvelope) -> None:
        if envelope.type not in (ROUTING_FLASH_ORDER_CREATED, ROUTING_FLASH_ORDER_REJECTED):
            return
        payload = envelope.payload
        try:
            activity_uid = UUID(str(payload["activity_uid"]))
            generation = int(payload["generation"])
            request_uid = UUID(str(payload["request_uid"]))
            target_status = (
                FlashRequestStatus.SUCCEEDED
                if envelope.type == ROUTING_FLASH_ORDER_CREATED
                else FlashRequestStatus.FAILED
            )
            await SaleKeys(activity_uid, generation).sync_terminal(redis, request_uid, target_status)
        except (KeyError, ValueError, TypeError, RedisError) as err:
            logger.warning("Post-commit Redis ledger sync skipped: %s", type(err).__name__)

    return _sync
