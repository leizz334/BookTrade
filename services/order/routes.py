"""External HTTP routes for Order Service (/api/v1/orders/* & /api/v1/flash-sales/orders/*/simulate-payment)."""

from __future__ import annotations

from hmac import compare_digest
from typing import Annotated
from urllib.parse import urlsplit
from uuid import UUID

from fastapi import APIRouter, Depends, Header, HTTPException, Query, Request, Response, status
from fastapi.security import APIKeyHeader
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession

from bt_common.auth_verify import AuthenticatedActor
from bt_common.errors import InvalidPaymentSignature, SimulatedPaymentUnavailable, UpstreamUnavailable

from .auth import require_user_or_admin
from .config import get_settings
from .db import get_session
from .schemas import (
    MAX_ORDER_PAGE,
    OrderCreateModel,
    OrderModel,
    OrderPage,
    PaymentReceipt,
    SimulatedPaymentModel,
)
from .service import OrderService, payment_signature

order_router = APIRouter()
flash_order_router = APIRouter()
order_service = OrderService()

payment_signature_header = APIKeyHeader(name="X-Simulated-Payment-Signature", auto_error=False)
IDEMPOTENCY_PATTERN = r"^[\x21-\x7e]+$"


def _require_writes_enabled() -> None:
    if not get_settings().ORDER_WRITES_ENABLED:
        raise UpstreamUnavailable("Order writes are gated closed", "order_writes_disabled")


@order_router.post("/payments/simulated", response_model=PaymentReceipt)
async def confirm_simulated_payment(
    data: SimulatedPaymentModel,
    session: AsyncSession = Depends(get_session),
    signature: str | None = Depends(payment_signature_header),
):
    _require_writes_enabled()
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
    responses={
        200: {"model": OrderModel, "description": "Replay of an existing order"},
        202: {"model": OrderModel, "description": "Order reservation pending asynchronous confirmation"},
    },
)
async def create_order(
    data: OrderCreateModel,
    request: Request,
    response: Response,
    key: str = Header(..., alias="Idempotency-Key", min_length=1, max_length=128, pattern=IDEMPOTENCY_PATTERN),
    session: AsyncSession = Depends(get_session),
    actor: AuthenticatedActor = Depends(require_user_or_admin),
):
    _require_writes_enabled()
    order, status_code = await order_service.create_order(
        data,
        key,
        session,
        actor=actor,
        inventory_client=request.app.state.inventory_client,
    )
    response.status_code = status_code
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
    _require_writes_enabled()
    return await order_service.cancel_order(order_uid, session, actor=actor)


# ---- Flash Order Simulated Payment Route (routed directly by Nginx ^~ /api/v1/flash-sales/orders/) ----


def _flash_isolated_mode() -> bool:
    """Fail-closed flash demo/test payment gate matching Inventory's isolated_mode()."""
    s = get_settings()
    pg = make_url(s.DATABASE_URL)
    redis = urlsplit(s.REDIS_URL)
    bt3_compose = (pg.host, pg.port, redis.hostname, redis.port) == ("postgres", 5432, "redis-critical", 6379)
    if s.FLASH_SALE_DEMO_MODE:
        return (
            not s.FLASH_SALE_TEST_MODE
            and bt3_compose
            and (pg.database, pg.username) == ("order_db", "bt3_order")
            and redis.path == "/0"
            and s.REDIS_KEY_PREFIX == "booktrade:bt3:demo:"
            and not pg.query
            and not redis.query
            and not redis.fragment
        )
    if not s.FLASH_SALE_TEST_MODE:
        return False
    if (pg.database, pg.username) != ("order_db", "bt3_order"):
        return False
    if not s.REDIS_KEY_PREFIX.startswith("booktrade:bt3:"):
        return False
    return bt3_compose and redis.path == "/0"


@flash_order_router.post("/orders/{order_uid}/simulate-payment", response_model=PaymentReceipt)
async def simulate_flash_payment(
    order_uid: UUID,
    session: AsyncSession = Depends(get_session),
    actor: AuthenticatedActor = Depends(require_user_or_admin),
):
    if not _flash_isolated_mode():
        raise HTTPException(404, "Flash admission is disabled")
    _require_writes_enabled()
    order = await order_service.get_order(order_uid, session, actor=actor)
    if order.buyer_uid != actor.uid or order.flash_activity_uid is None or order.item is None:
        raise HTTPException(404, "Flash order not available to this buyer")
    return await order_service.confirm_payment(
        SimulatedPaymentModel(
            order_uid=order.uid,
            txn_id=f"flash-demo-{order.uid}",
            amount_cents=order.item.total_cents,
        ),
        session,
    )
