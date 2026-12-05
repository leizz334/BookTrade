"""External HTTP routes for Trade Service (/listings, /orders, /flash-sales)."""

from __future__ import annotations

from hmac import compare_digest
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Header, HTTPException, Query, Request, Response, status
from fastapi.security import APIKeyHeader
from redis.exceptions import RedisError
from sqlalchemy.ext.asyncio import AsyncSession

from bt_common.auth_verify import AuthenticatedActor
from bt_common.errors import InvalidPaymentSignature, SimulatedPaymentUnavailable
from bt_common.telemetry import emit

from .auth import require_user_or_admin
from .config import get_settings
from .db import get_session
from .flash.admission import activate, submit, submit_pg
from .flash.maintenance import audit, maintain
from .flash.results import lookup
from .flash.runtime import FlashUnavailable, isolated_mode, redis_client
from .flash.service import ActivityConflict, ActivityNotFound, FlashSaleService, operation_uid
from .listings_service import ListingService
from .orders_service import OrderService, payment_signature
from .schemas import (
    MAX_INTEGER,
    MAX_LISTING_PAGE,
    MAX_ORDER_PAGE,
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
    OrderCreateModel,
    OrderModel,
    OrderPage,
    PaymentReceipt,
    PublicListingModel,
    PublicListingPage,
    PublicListingQuery,
    SimulatedPaymentModel,
    StockAdjustmentModel,
    StockRestockModel,
)

listing_router = APIRouter()
order_router = APIRouter()
flash_router = APIRouter()

listing_service = ListingService()
order_service = OrderService()
flash_service = FlashSaleService()

payment_signature_header = APIKeyHeader(name="X-Simulated-Payment-Signature", auto_error=False)
IDEMPOTENCY_PATTERN = r"^[\x21-\x7e]+$"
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


# ---- Orders (/api/v1/orders) ----


@order_router.post("/payments/simulated", response_model=PaymentReceipt)
async def confirm_simulated_payment(
    data: SimulatedPaymentModel,
    session: AsyncSession = Depends(get_session),
    signature: str | None = Depends(payment_signature_header),
):
    secret = get_settings().SIMULATED_PAYMENT_SECRET
    if len(secret.encode("utf-8")) < 32:
        raise SimulatedPaymentUnavailable()
    if not signature or not signature.isascii() or not compare_digest(signature, payment_signature(data, secret)):
        raise InvalidPaymentSignature()
    return await order_service.confirm_payment(data, session)


@order_router.post(
    "/",
    response_model=OrderModel,
    status_code=status.HTTP_201_CREATED,
    responses={200: {"model": OrderModel, "description": "Replay of an existing order"}},
)
async def create_order(
    data: OrderCreateModel,
    response: Response,
    key: str = Header(..., alias="Idempotency-Key", min_length=1, max_length=128, pattern=IDEMPOTENCY_PATTERN),
    session: AsyncSession = Depends(get_session),
    actor: AuthenticatedActor = Depends(require_user_or_admin),
):
    order, created = await order_service.create_order(data, key, session, actor=actor)
    if not created:
        response.status_code = status.HTTP_200_OK
    return order


@order_router.get("/me", response_model=OrderPage)
async def get_my_orders(
    session: AsyncSession = Depends(get_session),
    actor: AuthenticatedActor = Depends(require_user_or_admin),
    page: Annotated[int, Query(ge=1, le=MAX_ORDER_PAGE)] = 1,
    page_size: Annotated[int, Query(ge=1, le=100)] = 20,
):
    return await order_service.get_buyer_orders(actor.uid, page, page_size, session)


@order_router.get("/{order_uid}", response_model=OrderModel)
async def get_order(
    order_uid: UUID,
    session: AsyncSession = Depends(get_session),
    actor: AuthenticatedActor = Depends(require_user_or_admin),
):
    return await order_service.get_order(order_uid, session, actor=actor)


@order_router.post("/{order_uid}/cancel", response_model=OrderModel)
async def cancel_order(
    order_uid: UUID,
    session: AsyncSession = Depends(get_session),
    actor: AuthenticatedActor = Depends(require_user_or_admin),
):
    return await order_service.cancel_order(order_uid, session, actor=actor)


# ---- Flash Sales (/api/v1/flash-sales) ----


def _require_test_mode() -> None:
    if not isolated_mode():
        raise HTTPException(404, "Flash admission is disabled")


@flash_router.post("/", response_model=FlashActivityView, status_code=201)
async def create_activity(
    data: FlashActivityCreate,
    session: AsyncSession = Depends(get_session),
    actor: AuthenticatedActor = Depends(require_user_or_admin),
):
    _require_test_mode()
    try:
        return await flash_service.create(data, session, actor=actor)
    except ActivityConflict:
        raise HTTPException(409, "Activity window has ended") from None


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


@flash_router.post("/orders/{order_uid}/simulate-payment", response_model=PaymentReceipt)
async def simulate_flash_payment(
    order_uid: UUID,
    session: AsyncSession = Depends(get_session),
    actor: AuthenticatedActor = Depends(require_user_or_admin),
):
    _require_test_mode()
    order = await order_service.get_order(order_uid, session, actor=actor)
    if order.buyer_uid != actor.uid or order.flash_activity_uid is None:
        raise HTTPException(404, "Flash order not available to this buyer")
    return await order_service.confirm_payment(
        SimulatedPaymentModel(
            order_uid=order.uid,
            txn_id=f"flash-demo-{order.uid}",
            amount_cents=order.item.total_cents,
        ),
        session,
    )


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
    _require_test_mode()
    try:
        async with redis_client() as redis:
            return await activate(session, redis, activity_uid, actor)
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
    session: AsyncSession = Depends(get_session),
    actor: AuthenticatedActor = Depends(require_user_or_admin),
):
    _require_test_mode()
    uid = operation_uid(activity_uid, actor.uid, key)
    try:
        async with redis_client() as redis:
            result = await submit(session, redis, activity_uid, actor, key, data, generation)
    except ActivityNotFound:
        raise HTTPException(404, "Activity not found") from None
    except ActivityConflict:
        raise HTTPException(409, "Activity does not accept Redis purchases") from None
    except (RedisError, FlashUnavailable):
        result = FlashResult(request_id=f"{activity_uid}.{uid}", status="UNKNOWN")
    response.status_code = {
        "QUEUED": 202,
        "SUCCEEDED": 200,
        "FAILED": 409,
        "UNKNOWN": 503,
        "PROCESSING": 503,
    }[result.status]
    emit("flash.admission", service="trade", flash_request_id=uid, order_id=result.order_uid, outcome=result.status)
    return result


@flash_router.get("/requests/{request_id}", response_model=FlashResult)
async def get_purchase_result(
    request_id: str,
    response: Response,
    session: AsyncSession = Depends(get_session),
    actor: AuthenticatedActor = Depends(require_user_or_admin),
):
    _require_test_mode()
    response.headers["Cache-Control"] = "no-store"
    try:
        activity_uid, uid = (UUID(part) for part in request_id.split("."))
    except ValueError:
        raise HTTPException(422, "Malformed flash request ID") from None
    async with redis_client() as redis:
        return await lookup(session, redis, activity_uid, uid, actor)


async def _manage_phase(
    activity_uid: UUID,
    session: AsyncSession,
    actor: AuthenticatedActor,
    *,
    close: bool,
    generation: int | None = None,
):
    _require_test_mode()
    try:
        async with redis_client() as redis:
            return await maintain(session, redis, activity_uid, actor, close=close, generation=generation)
    except ActivityNotFound:
        raise HTTPException(404, "Activity not found") from None
    except ActivityConflict:
        raise HTTPException(409, "Activity phase or inventory conflict") from None
    except (RedisError, FlashUnavailable):
        raise HTTPException(503, "Recovery incomplete; retry the same action") from None


@flash_router.post("/{activity_uid}/recover", response_model=FlashActivityView)
async def recover_activity(
    activity_uid: UUID,
    generation: int = Header(..., alias="X-Flash-Generation", ge=1),
    session: AsyncSession = Depends(get_session),
    actor: AuthenticatedActor = Depends(require_user_or_admin),
):
    return await _manage_phase(activity_uid, session, actor, close=False, generation=generation)


@flash_router.post("/{activity_uid}/close", response_model=FlashActivityView)
async def close_activity(
    activity_uid: UUID,
    session: AsyncSession = Depends(get_session),
    actor: AuthenticatedActor = Depends(require_user_or_admin),
):
    return await _manage_phase(activity_uid, session, actor, close=True)


@flash_router.get("/{activity_uid}/reconciliation", response_model=dict[str, int])
async def reconcile_activity(
    activity_uid: UUID,
    session: AsyncSession = Depends(get_session),
    actor: AuthenticatedActor = Depends(require_user_or_admin),
):
    _require_test_mode()
    try:
        return await audit(session, activity_uid, actor)
    except ActivityNotFound:
        raise HTTPException(404, "Activity not found") from None


@flash_router.post(
    "/{activity_uid}/purchase/pg",
    response_model=FlashResult,
    responses={409: {"model": FlashResult}},
)
async def purchase_pg_control(
    activity_uid: UUID,
    data: FlashPurchase,
    response: Response,
    key: str = Header(..., alias="Idempotency-Key", min_length=1, max_length=128, pattern=IDEMPOTENCY_PATTERN),
    generation: int = Header(..., alias="X-Flash-Generation", ge=1),
    session: AsyncSession = Depends(get_session),
    actor: AuthenticatedActor = Depends(require_user_or_admin),
):
    _require_test_mode()
    try:
        result = await submit_pg(session, activity_uid, actor, key, data, generation)
    except ActivityNotFound:
        raise HTTPException(404, "Activity not found") from None
    except ActivityConflict:
        raise HTTPException(409, "Activity does not accept PG control purchases") from None
    if result.status != "SUCCEEDED":
        response.status_code = 409
    return result
