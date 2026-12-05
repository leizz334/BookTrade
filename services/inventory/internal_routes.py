"""Internal service-to-service routes for Inventory Service (/internal/v1/*)."""

from __future__ import annotations

from uuid import UUID

from fastapi import APIRouter, Depends, Query, Request
from fastapi.responses import JSONResponse
from sqlalchemy.ext.asyncio import AsyncSession

from bt_common.internal_auth import require_internal_service

from .config import get_settings
from .db import get_session, get_session_factory
from .projections import check_and_establish_delete_barrier, rebuild_projections, reconcile_projections
from .reservations_service import (
    ReservationRejectedError,
    get_reservation,
    list_stale_reservations,
    reconcile_inventory,
    reserve_stock,
)
from .schemas import DeleteBarrierRequest, ReservationSnapshotModel, ReserveStockRequest

internal_inventory_router = APIRouter(prefix="/internal/v1", include_in_schema=False)
ALLOWED_CALLERS = {"catalog", "inventory", "order", "auth", "trade"}


@internal_inventory_router.post("/catalog-barriers/books/{book_uid}/delete-check")
async def catalog_delete_barrier(
    book_uid: UUID,
    body: DeleteBarrierRequest,
    _caller: str = require_internal_service(
        lambda: get_settings().INTERNAL_SERVICE_SECRET,
        allowed_services={"catalog", "inventory", "trade"},
    ),
    session: AsyncSession = Depends(get_session),
):
    """V2 Contract Section 2 deletion barrier row-lock check inside inventory_db."""
    established = await check_and_establish_delete_barrier(session, book_uid, body.catalog_version)
    if not established:
        return JSONResponse(
            status_code=409,
            content={"message": "Book is referenced by a listing", "error_code": "book_has_listings"},
        )
    return {"status": "BarrierEstablished", "book_uid": str(book_uid)}


@internal_inventory_router.post("/reservations", response_model=ReservationSnapshotModel)
async def internal_reserve_stock(
    body: ReserveStockRequest,
    _caller: str = require_internal_service(
        lambda: get_settings().INTERNAL_SERVICE_SECRET,
        allowed_services={"order", "inventory"},
    ),
    session: AsyncSession = Depends(get_session),
):
    """Synchronous idempotent stock reservation RPC (Order -> Inventory)."""
    try:
        return await reserve_stock(session, body)
    except ReservationRejectedError as err:
        return JSONResponse(
            status_code=err.status_code,
            content={"error_code": err.failure_code, "message": err.detail},
        )


@internal_inventory_router.get("/reservations/stale")
async def internal_stale_reservations(
    older_than_seconds: int = Query(default=1200, ge=0, le=86400 * 30),
    limit: int = Query(default=100, ge=1, le=500),
    _caller: str = require_internal_service(
        lambda: get_settings().INTERNAL_SERVICE_SECRET,
        allowed_services={"order", "inventory"},
    ),
    session: AsyncSession = Depends(get_session),
):
    items = await list_stale_reservations(session, older_than_seconds=older_than_seconds, limit=limit)
    return {"count": len(items), "items": items}


@internal_inventory_router.get("/reservations/{reservation_id}", response_model=ReservationSnapshotModel)
async def internal_get_reservation(
    reservation_id: UUID,
    _caller: str = require_internal_service(
        lambda: get_settings().INTERNAL_SERVICE_SECRET,
        allowed_services={"order", "inventory"},
    ),
    session: AsyncSession = Depends(get_session),
):
    """Safe read endpoint for Order Saga recovery probing."""
    snap = await get_reservation(session, reservation_id)
    if snap is None:
        return JSONResponse(
            status_code=404,
            content={"error_code": "RESERVATION_NOT_FOUND", "message": "Reservation not found"},
        )
    return snap


@internal_inventory_router.get("/reconciliation")
async def internal_inventory_reconciliation(
    stale_threshold_seconds: int = Query(default=1200, ge=0, le=86400 * 30),
    _caller: str = require_internal_service(
        lambda: get_settings().INTERNAL_SERVICE_SECRET,
        allowed_services={"order", "inventory"},
    ),
    session: AsyncSession = Depends(get_session),
):
    return await reconcile_inventory(session, stale_threshold_seconds=stale_threshold_seconds)


@internal_inventory_router.post("/projections/rebuild")
async def internal_rebuild_projections(
    request: Request,
    reconcile_deletes: bool = True,
    _caller: str = require_internal_service(
        lambda: get_settings().INTERNAL_SERVICE_SECRET,
        allowed_services=ALLOWED_CALLERS,
    ),
):
    return await rebuild_projections(
        get_session_factory(),
        catalog_client=request.app.state.catalog_client,
        auth_client=request.app.state.auth_client,
        reconcile_deletes=reconcile_deletes,
    )


@internal_inventory_router.get("/projections/reconcile")
async def internal_reconcile_projections(
    request: Request,
    _caller: str = require_internal_service(
        lambda: get_settings().INTERNAL_SERVICE_SECRET,
        allowed_services=ALLOWED_CALLERS,
    ),
):
    return await reconcile_projections(
        get_session_factory(),
        catalog_client=request.app.state.catalog_client,
        auth_client=request.app.state.auth_client,
    )
