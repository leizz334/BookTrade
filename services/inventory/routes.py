"""External HTTP routes for Inventory Service (/api/v1/listings/* and M3 public /api/v1/flash-sales/*)."""

from __future__ import annotations

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response, status
from sqlalchemy.ext.asyncio import AsyncSession

from bt_common.auth_verify import AuthenticatedActor

from .auth import require_user_or_admin
from .db import get_session
from .flash_read_service import FlashReadService
from .listings_service import ListingService
from .schemas import (
    MAX_INTEGER,
    MAX_LISTING_PAGE,
    FlashActivityPage,
    FlashActivityPublicView,
    FlashCapabilities,
    ListingCreateModel,
    ListingModel,
    ListingPage,
    ListingPriceModel,
    ListingSort,
    PublicListingModel,
    PublicListingPage,
    PublicListingQuery,
    StockAdjustmentModel,
    StockRestockModel,
)

listing_router = APIRouter()
flash_router = APIRouter()

listing_service = ListingService()
flash_read_service = FlashReadService()

FILTER_PATTERN = r"^[^\x00]*[^\x00\s\x1c-\x1f][^\x00]*$"


def public_listing_query(
    page: Annotated[int, Query(ge=1, le=MAX_LISTING_PAGE)] = 1,
    page_size: Annotated[int, Query(ge=1, le=100)] = 20,
    book_uid: UUID | None = None,
    q: Annotated[str | None, Query(max_length=100, pattern=FILTER_PATTERN)] = None,
    in_stock: bool | None = None,
    max_price_cents: Annotated[int | None, Query(gt=0, le=MAX_INTEGER)] = None,
    sort: ListingSort = "latest",
) -> PublicListingQuery:
    return PublicListingQuery(page, page_size, book_uid, q.strip() if q else None, in_stock, max_price_cents, sort)


# ---- Listings (/api/v1/listings) ----


@listing_router.get("/", response_model=PublicListingPage)
async def browse_listings(
    session: AsyncSession = Depends(get_session),
    query: PublicListingQuery = Depends(public_listing_query),
):
    return await listing_service.get_public_page(query, session)


@listing_router.post("/", response_model=ListingModel, status_code=status.HTTP_201_CREATED)
async def create_listing(
    data: ListingCreateModel,
    request: Request,
    session: AsyncSession = Depends(get_session),
    actor: AuthenticatedActor = Depends(require_user_or_admin),
):
    return await listing_service.create_listing(
        data,
        session,
        actor=actor,
        catalog_client=request.app.state.catalog_client,
        auth_client=request.app.state.auth_client,
    )


@listing_router.get("/me", response_model=ListingPage)
async def get_my_listings(
    session: AsyncSession = Depends(get_session),
    actor: AuthenticatedActor = Depends(require_user_or_admin),
    page: Annotated[int, Query(ge=1, le=MAX_LISTING_PAGE)] = 1,
    page_size: Annotated[int, Query(ge=1, le=100)] = 20,
):
    return await listing_service.get_seller_listings(actor.uid, page, page_size, session)


@listing_router.get("/{listing_uid}", response_model=PublicListingModel | ListingModel)
async def get_listing(
    listing_uid: UUID,
    include_context: bool = False,
    session: AsyncSession = Depends(get_session),
):
    if include_context:
        return await listing_service.get_public_listing(listing_uid, session)
    return await listing_service.get_active_listing(listing_uid, session)


@listing_router.patch("/{listing_uid}", response_model=ListingModel)
async def update_listing_price(
    listing_uid: UUID,
    data: ListingPriceModel,
    session: AsyncSession = Depends(get_session),
    actor: AuthenticatedActor = Depends(require_user_or_admin),
):
    return await listing_service.update_price(listing_uid, data, session, actor=actor)


@listing_router.post("/{listing_uid}/deactivate", response_model=ListingModel)
async def deactivate_listing(
    listing_uid: UUID,
    session: AsyncSession = Depends(get_session),
    actor: AuthenticatedActor = Depends(require_user_or_admin),
):
    return await listing_service.deactivate(listing_uid, session, actor=actor)


@listing_router.post("/{listing_uid}/stock/restock", response_model=ListingModel)
async def restock_listing(
    listing_uid: UUID,
    data: StockRestockModel,
    session: AsyncSession = Depends(get_session),
    actor: AuthenticatedActor = Depends(require_user_or_admin),
):
    return await listing_service.adjust_stock(listing_uid, data.quantity, session, actor=actor)


@listing_router.patch("/{listing_uid}/stock", response_model=ListingModel)
async def adjust_listing_stock(
    listing_uid: UUID,
    data: StockAdjustmentModel,
    session: AsyncSession = Depends(get_session),
    actor: AuthenticatedActor = Depends(require_user_or_admin),
):
    return await listing_service.adjust_stock(listing_uid, data.delta, session, actor=actor)


# ---- Flash Sales M3 Compatibility Contract (/api/v1/flash-sales) ----
# Public reads stay live from inventory_db; write/admission endpoints stay fail-closed (404)
# until BT3-M4 delivers cross-service Redis Lua + Stream -> RabbitMQ -> Order creation.


def _flash_write_gated() -> HTTPException:
    return HTTPException(
        status_code=404,
        detail="Flash admission is disabled until BT3-M4 cross-service flash loop is enabled",
    )


@flash_router.get("/", response_model=FlashActivityPage)
async def list_activities(
    response: Response,
    session: AsyncSession = Depends(get_session),
    page: Annotated[int, Query(ge=1, le=10_000)] = 1,
    page_size: Annotated[int, Query(ge=1, le=100)] = 20,
):
    response.headers["Cache-Control"] = "no-store"
    rows = await flash_read_service.page(session, page, page_size)
    return {"items": rows[:page_size], "has_next": len(rows) > page_size}


@flash_router.get("/capabilities", response_model=FlashCapabilities)
async def capabilities(response: Response):
    response.headers["Cache-Control"] = "no-store"
    return FlashCapabilities(test_purchases=False)


@flash_router.post("/")
async def create_activity_gated(_actor: AuthenticatedActor = Depends(require_user_or_admin)):
    raise _flash_write_gated()


@flash_router.get("/requests/{request_id}")
async def get_purchase_result_gated(request_id: str, _actor: AuthenticatedActor = Depends(require_user_or_admin)):
    raise _flash_write_gated()


@flash_router.get("/{activity_uid}", response_model=FlashActivityPublicView)
async def get_activity(
    activity_uid: UUID,
    response: Response,
    session: AsyncSession = Depends(get_session),
):
    response.headers["Cache-Control"] = "no-store"
    view = await flash_read_service.get(activity_uid, session)
    if view is None:
        raise HTTPException(404, "Activity not found")
    return view


@flash_router.post("/{activity_uid}/activate")
async def activate_activity_gated(activity_uid: UUID, _actor: AuthenticatedActor = Depends(require_user_or_admin)):
    raise _flash_write_gated()


@flash_router.post("/{activity_uid}/purchase")
async def purchase_activity_gated(activity_uid: UUID, _actor: AuthenticatedActor = Depends(require_user_or_admin)):
    raise _flash_write_gated()


@flash_router.post("/{activity_uid}/purchase/pg")
async def purchase_pg_gated(activity_uid: UUID, _actor: AuthenticatedActor = Depends(require_user_or_admin)):
    raise _flash_write_gated()


@flash_router.post("/{activity_uid}/recover")
async def recover_activity_gated(activity_uid: UUID, _actor: AuthenticatedActor = Depends(require_user_or_admin)):
    raise _flash_write_gated()


@flash_router.post("/{activity_uid}/close")
async def close_activity_gated(activity_uid: UUID, _actor: AuthenticatedActor = Depends(require_user_or_admin)):
    raise _flash_write_gated()


@flash_router.get("/{activity_uid}/reconciliation")
async def reconcile_activity_gated(activity_uid: UUID, _actor: AuthenticatedActor = Depends(require_user_or_admin)):
    raise _flash_write_gated()
