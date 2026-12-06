"""Internal service-to-service routes for Order Service (/internal/v1/*)."""

from __future__ import annotations

from uuid import UUID

from fastapi import APIRouter, Depends, Query, Request
from fastapi.responses import JSONResponse
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from bt_common.internal_auth import require_internal_service

from .config import get_settings
from .db import get_session, get_session_factory
from .models import Order, OrderItem, OrderPayment, SagaOperation
from .reconciliation import reconcile_sagas_and_inventory, redrive_stuck_settlements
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


@internal_order_router.get("/flash-activities/{activity_uid}/counts")
async def get_flash_activity_order_counts(
    activity_uid: UUID,
    _caller: str = require_internal_service(
        lambda: get_settings().INTERNAL_SERVICE_SECRET,
        allowed_services=ALLOWED_CALLERS,
    ),
    session: AsyncSession = Depends(get_session),
):
    """Read-only per-activity flash order counts for Inventory cross-service reconciliation."""
    rows = (
        await session.execute(
            select(Order.status, func.count())
            .where(Order.flash_activity_uid == activity_uid)
            .group_by(Order.status)
        )
    ).all()
    by_status = {str(st): int(cnt) for st, cnt in rows}
    agg = (
        await session.execute(
            select(
                func.count(Order.uid),
                func.count(func.distinct(Order.buyer_uid)),
                func.coalesce(func.sum(OrderItem.quantity), 0),
            )
            .join(OrderItem, OrderItem.order_uid == Order.uid)
            .where(Order.flash_activity_uid == activity_uid)
        )
    ).one()
    return {
        "activity_uid": str(activity_uid),
        "pending_payment": by_status.get("PENDING_PAYMENT", 0),
        "paid": by_status.get("PAID", 0),
        "cancelled": by_status.get("CANCELLED", 0),
        "total_orders": int(agg[0]),
        "unique_buyers": int(agg[1]),
        "total_units": int(agg[2]),
    }


@internal_order_router.get("/reconciliation")
async def internal_reconcile(
    request: Request,
    stale_threshold_seconds: int = Query(default=1200, ge=0, le=86400 * 30),
    _caller: str = require_internal_service(
        lambda: get_settings().INTERNAL_SERVICE_SECRET,
        allowed_services=ALLOWED_CALLERS,
    ),
):
    """Cross-service Order <-> Inventory Saga & conservation reconciliation via internal RPC."""
    return await reconcile_sagas_and_inventory(
        get_session_factory(),
        request.app.state.inventory_client,
        stale_threshold_seconds=stale_threshold_seconds,
    )


@internal_order_router.post("/sagas/redrive-settlements")
async def internal_redrive_settlements(
    request: Request,
    min_age_seconds: int = Query(default=15, ge=0, le=86400),
    _caller: str = require_internal_service(
        lambda: get_settings().INTERNAL_SERVICE_SECRET,
        allowed_services=ALLOWED_CALLERS,
    ),
):
    """Re-drive stuck PENDING_COMMIT / PENDING_RELEASE settlements or escalate to BLOCKED."""
    return await redrive_stuck_settlements(
        get_session_factory(),
        request.app.state.inventory_client,
        min_age_seconds=min_age_seconds,
    )
