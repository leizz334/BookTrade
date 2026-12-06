"""External HTTP routes for Inventory Service (/api/v1/listings/* and /api/v1/flash-sales/*)."""

from __future__ import annotations

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Header, HTTPException, Query, Request, Response, status
from redis.exceptions import RedisError
from sqlalchemy.ext.asyncio import AsyncSession

from bt_common.auth_verify import AuthenticatedActor
from bt_common.telemetry import emit

from .auth import require_user_or_admin
from .db import get_session, get_session_factory
from .flash.admission import activate, submit
from .flash.maintenance import audit, maintain
from .flash.results import lookup
from .flash.runtime import FlashUnavailable, get_flash_redis, isolated_mode
from .flash.service import ActivityConflict, ActivityNotFound, FlashSaleService, operation_uid
from .listings_service import ListingService
from .models import FlashRequestStatus
from .schemas import (
    MAX_INTEGER,
    MAX_LISTING_PAGE,
    FlashActivityCreate,
    FlashActivityPage,
    FlashActivityPublicView,
    FlashActivityView,
    FlashCapabilities,
    FlashPurchase,
    FlashResult,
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
flash_service = FlashSaleService()

FILTER_PATTERN = r"^[^\x00]*[^\x00\s\x1c-\x1f][^\x00]*$"
IDEMPOTENCY_PATTERN = r"^[\x21-\x7e]+$"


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


# ---- Flash Sales (/api/v1/flash-sales) ----
# Public reads stay live from inventory_db; write/admission endpoints are fail-closed (404)
# unless explicitly enabled via isolated BT3 FLASH_SALE_TEST_MODE / FLASH_SALE_DEMO_MODE.


def _require_flash_enabled() -> None:
    if not isolated_mode():
        raise HTTPException(
            status_code=404,
            detail="Flash admission is disabled",
        )


@flash_router.post("/", response_model=FlashActivityView, status_code=201)
async def create_activity(
    data: FlashActivityCreate,
    session: AsyncSession = Depends(get_session),
    actor: AuthenticatedActor = Depends(require_user_or_admin),
):
    _require_flash_enabled()
    try:
        return await flash_service.create(data, session, actor=actor)
    except ActivityConflict:
        raise HTTPException(409, "Activity window ended or unsupported admission mode") from None


@flash_router.get("/", response_model=FlashActivityPage)
async def list_activities(
    response: Response,
    session: AsyncSession = Depends(get_session),
    page: Annotated[int, Query(ge=1, le=10_000)] = 1,
    page_size: Annotated[int, Query(ge=1, le=100)] = 20,
):
    response.headers["Cache-Control"] = "no-store"
    rows = await flash_service.page(session, page, page_size)
    return {"items": rows[:page_size], "has_next": len(rows) > page_size}


@flash_router.get("/capabilities", response_model=FlashCapabilities)
async def capabilities(response: Response):
    response.headers["Cache-Control"] = "no-store"
    return FlashCapabilities(test_purchases=isolated_mode())


@flash_router.get("/requests/{request_id}", response_model=FlashResult)
async def get_purchase_result(
    request_id: str,
    response: Response,
    session: AsyncSession = Depends(get_session),
    actor: AuthenticatedActor = Depends(require_user_or_admin),
):
    _require_flash_enabled()
    response.headers["Cache-Control"] = "no-store"
    try:
        activity_uid, uid = (UUID(part) for part in request_id.split("."))
    except ValueError:
        raise HTTPException(422, "Malformed flash request ID") from None
    return await lookup(session, get_flash_redis(), activity_uid, uid, actor)


@flash_router.get("/{activity_uid}", response_model=FlashActivityPublicView)
async def get_activity(
    activity_uid: UUID,
    response: Response,
    session: AsyncSession = Depends(get_session),
):
    response.headers["Cache-Control"] = "no-store"
    try:
        return await flash_service.public_get(activity_uid, session)
    except ActivityNotFound:
        raise HTTPException(404, "Activity not found") from None


@flash_router.post("/{activity_uid}/activate", response_model=FlashActivityView)
async def activate_activity(
    activity_uid: UUID,
    session: AsyncSession = Depends(get_session),
    actor: AuthenticatedActor = Depends(require_user_or_admin),
):
    _require_flash_enabled()
    try:
        return await activate(session, get_flash_redis(), activity_uid, actor)
    except ActivityNotFound:
        raise HTTPException(404, "Activity not found") from None
    except ActivityConflict:
        raise HTTPException(409, "Activity cannot be activated") from None
    except (RedisError, FlashUnavailable):
        raise HTTPException(503, "Flash admission unavailable") from None


@flash_router.post(
    "/{activity_uid}/purchase",
    response_model=FlashResult,
    status_code=202,
    responses={200: {"model": FlashResult}, 409: {"model": FlashResult}, 503: {"model": FlashResult}},
)
async def purchase_activity(
    activity_uid: UUID,
    data: FlashPurchase,
    response: Response,
    key: str = Header(..., alias="Idempotency-Key", min_length=1, max_length=128, pattern=IDEMPOTENCY_PATTERN),
    generation: int = Header(..., alias="X-Flash-Generation", ge=1),
    actor: AuthenticatedActor = Depends(require_user_or_admin),
):
    _require_flash_enabled()
    uid = operation_uid(activity_uid, actor.uid, key)
    try:
        result = await submit(get_session_factory(), get_flash_redis(), activity_uid, actor, key, data, generation)
    except ActivityNotFound:
        raise HTTPException(404, "Activity not found") from None
    except ActivityConflict:
        raise HTTPException(409, "Activity does not accept Redis purchases") from None
    except (RedisError, FlashUnavailable):
        result = FlashResult(request_id=f"{activity_uid}.{uid}", status=FlashRequestStatus.UNKNOWN)
    response.status_code = {
        FlashRequestStatus.QUEUED: 202,
        FlashRequestStatus.PROCESSING: 202,
        FlashRequestStatus.SUCCEEDED: 200,
        FlashRequestStatus.FAILED: 409,
        FlashRequestStatus.PREPARING: 503,
        FlashRequestStatus.UNKNOWN: 503,
    }[result.status]
    emit("flash.admission", service="inventory", flash_request_id=uid, order_id=result.order_uid, outcome=result.status)
    return result


@flash_router.post("/{activity_uid}/purchase/pg")
async def purchase_pg_disabled(activity_uid: UUID, _actor: AuthenticatedActor = Depends(require_user_or_admin)):
    raise HTTPException(
        status_code=404,
        detail="Single-DB PG_TEST control lane is disabled after Inventory/Order split; use REDIS cross-service lane",
    )


async def _manage_phase(
    activity_uid: UUID,
    request: Request,
    session: AsyncSession,
    actor: AuthenticatedActor,
    *,
    close: bool,
    generation: int | None = None,
):
    _require_flash_enabled()
    try:
        return await maintain(
            session,
            get_flash_redis(),
            activity_uid,
            actor,
            close=close,
            generation=generation,
            order_client=request.app.state.order_client,
        )
    except ActivityNotFound:
        raise HTTPException(404, "Activity not found") from None
    except ActivityConflict:
        raise HTTPException(409, "Activity phase or inventory conflict") from None
    except (RedisError, FlashUnavailable):
        raise HTTPException(503, "Recovery or close incomplete; retry the same action") from None


@flash_router.post("/{activity_uid}/recover", response_model=FlashActivityView)
async def recover_activity(
    activity_uid: UUID,
    request: Request,
    generation: int = Header(..., alias="X-Flash-Generation", ge=1),
    session: AsyncSession = Depends(get_session),
    actor: AuthenticatedActor = Depends(require_user_or_admin),
):
    return await _manage_phase(activity_uid, request, session, actor, close=False, generation=generation)


@flash_router.post("/{activity_uid}/close", response_model=FlashActivityView)
async def close_activity(
    activity_uid: UUID,
    request: Request,
    session: AsyncSession = Depends(get_session),
    actor: AuthenticatedActor = Depends(require_user_or_admin),
):
    return await _manage_phase(activity_uid, request, session, actor, close=True)


@flash_router.get("/{activity_uid}/reconciliation", response_model=dict[str, int])
async def reconcile_activity(
    activity_uid: UUID,
    request: Request,
    session: AsyncSession = Depends(get_session),
    actor: AuthenticatedActor = Depends(require_user_or_admin),
):
    _require_flash_enabled()
    try:
        return await audit(session, activity_uid, actor, order_client=request.app.state.order_client)
    except ActivityNotFound:
        raise HTTPException(404, "Activity not found") from None
