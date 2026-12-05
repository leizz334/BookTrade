"""Public read-only flash-sale catalog queries for Inventory Service (M3-M4 compatibility contract).

During BT3-M3:
- Public GET /api/v1/flash-sales/ and GET /api/v1/flash-sales/{uid} remain live from inventory_db
  using a single joined query over flash_activities + listings + projections + DB server_time.
- GET /api/v1/flash-sales/capabilities returns {"test_purchases": false}.
- Write/admission endpoints remain safely closed (404) until BT3-M4 delivers cross-service flash
  admission + async order creation + compensation without bypassing database isolation.
"""

from __future__ import annotations

from uuid import UUID

from sqlalchemy import case, func, select
from sqlalchemy.ext.asyncio import AsyncSession

from .listings_service import listing_with_context
from .models import (
    BookCatalogProjection,
    FlashActivityStatus,
    InventoryFlashActivity,
    InventoryListing,
    SellerProjection,
)
from .schemas import FlashActivityPublicView

PUBLIC_FLASH_ACTIVITIES = (
    select(
        InventoryFlashActivity,
        InventoryListing,
        BookCatalogProjection,
        SellerProjection.username,
        func.clock_timestamp().label("server_time"),
    )
    .join(InventoryListing, InventoryListing.uid == InventoryFlashActivity.listing_uid)
    .join(BookCatalogProjection, BookCatalogProjection.book_uid == InventoryListing.book_uid)
    .join(SellerProjection, SellerProjection.user_uid == InventoryListing.seller_uid)
)


def _public_rank():
    now = func.clock_timestamp()
    return case(
        (
            (InventoryFlashActivity.status == FlashActivityStatus.ACTIVE)
            & (InventoryFlashActivity.starts_at <= now)
            & (InventoryFlashActivity.ends_at > now),
            0,
        ),
        (InventoryFlashActivity.status.in_([FlashActivityStatus.READY, FlashActivityStatus.ACTIVE]), 1),
        (InventoryFlashActivity.status == FlashActivityStatus.PAUSED, 2),
        else_=3,
    )


def _to_public_view(row) -> FlashActivityPublicView:
    activity, listing, book_proj, username, server_time = row
    return FlashActivityPublicView(
        uid=activity.uid,
        listing_uid=activity.listing_uid,
        admission_mode=activity.admission_mode,
        price_cents=activity.price_cents,
        quota=activity.quota,
        generation=activity.generation,
        status=FlashActivityStatus(activity.status),
        available=activity.available,
        reserved=activity.reserved,
        sold=activity.sold,
        returned=activity.returned,
        starts_at=activity.starts_at,
        ends_at=activity.ends_at,
        listing=listing_with_context((listing, book_proj, username)),
        server_time=server_time,
    )


class FlashReadService:
    async def page(self, session: AsyncSession, page: int, page_size: int) -> list[FlashActivityPublicView]:
        stmt = (
            PUBLIC_FLASH_ACTIVITIES.order_by(
                _public_rank(),
                InventoryFlashActivity.starts_at.asc(),
                InventoryFlashActivity.uid.desc(),
            )
            .offset((page - 1) * page_size)
            .limit(page_size + 1)
        )
        rows = (await session.execute(stmt)).all()
        return [_to_public_view(row) for row in rows]

    async def get(self, activity_uid: UUID, session: AsyncSession) -> FlashActivityPublicView | None:
        row = (
            await session.execute(PUBLIC_FLASH_ACTIVITIES.where(InventoryFlashActivity.uid == activity_uid))
        ).one_or_none()
        if row is None:
            return None
        return _to_public_view(row)
