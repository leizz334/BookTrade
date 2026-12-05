"""Internal service-to-service routes for Order Service (/internal/v1/*)."""

from __future__ import annotations

from uuid import UUID

from fastapi import APIRouter, Depends
from fastapi.responses import JSONResponse
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from bt_common.internal_auth import require_internal_service

from .config import get_settings
from .db import get_session
from .models import Order, OrderItem, OrderPayment, SagaOperation
from .schemas import SagaOperationView

internal_order_router = APIRouter(prefix="/internal/v1", include_in_schema=False)
ALLOWED_CALLERS = {"order", "inventory", "catalog", "auth"}


@internal_order_router.get("/orders/{order_uid}/summary")
async def get_order_summary(
    order_uid: UUID,
    _caller: str = require_internal_service(
        lambda: get_settings().INTERNAL_SERVICE_SECRET,
        allowed_services=ALLOWED_CALLERS,
    ),
    session: AsyncSession = Depends(get_session),
):
    """Read-only order & saga summary for cross-service reconciliation."""
    order = await session.get(Order, order_uid)
    item = await session.get(OrderItem, order_uid) if order is not None else None
    payment = (
        await session.execute(select(OrderPayment).where(OrderPayment.order_uid == order_uid))
    ).scalar_one_or_none()
    saga = (
        await session.execute(select(SagaOperation).where(SagaOperation.order_uid == order_uid))
    ).scalar_one_or_none()
    if order is None and saga is None:
        return JSONResponse(status_code=404, content={"error_code": "order_not_found"})
    return {
        "order_uid": str(order_uid),
        "order_status": order.status if order is not None else None,
        "has_item": item is not None,
        "has_payment": payment is not None,
        "total_cents": int(item.total_cents) if item is not None else None,
        "saga": SagaOperationView.model_validate(saga).model_dump(mode="json") if saga is not None else None,
    }


@internal_order_router.get("/sagas/summary")
async def get_sagas_summary(
    _caller: str = require_internal_service(
        lambda: get_settings().INTERNAL_SERVICE_SECRET,
        allowed_services=ALLOWED_CALLERS,
    ),
    session: AsyncSession = Depends(get_session),
):
    """Aggregate Saga & Order status counts for health and cross-service reconciliation."""
    order_counts = {
        str(k): int(v)
        for k, v in (await session.execute(select(Order.status, func.count()).group_by(Order.status))).all()
    }
    saga_status_counts = {
        str(k): int(v)
        for k, v in (
            await session.execute(select(SagaOperation.status, func.count()).group_by(SagaOperation.status))
        ).all()
    }
    settlement_counts = {
        str(k): int(v)
        for k, v in (
            await session.execute(
                select(SagaOperation.settlement_state, func.count()).group_by(SagaOperation.settlement_state)
            )
        ).all()
    }
    return {
        "order_counts": order_counts,
        "saga_status_counts": saga_status_counts,
        "settlement_counts": settlement_counts,
    }
