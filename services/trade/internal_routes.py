"""Internal service-to-service routes for Trade Service (/internal/v1/*)."""

from __future__ import annotations

from uuid import UUID

from fastapi import APIRouter, Depends, Request
from fastapi.responses import JSONResponse
from sqlalchemy.ext.asyncio import AsyncSession

from bt_common.internal_auth import require_internal_service

from .config import get_settings
from .db import get_session, get_session_factory
from .projections import check_and_establish_delete_barrier, rebuild_projections, reconcile_projections
from .schemas import DeleteBarrierRequest

internal_trade_router = APIRouter(prefix="/internal/v1", include_in_schema=False)
ALLOWED_CALLERS = {"catalog", "trade", "auth", "compat"}


@internal_trade_router.post("/catalog-barriers/books/{book_uid}/delete-check")
async def catalog_delete_barrier(
    book_uid: UUID,
    body: DeleteBarrierRequest,
    _caller: str = require_internal_service(
        lambda: get_settings().INTERNAL_SERVICE_SECRET,
        allowed_services={"catalog", "trade"},
    ),
    session: AsyncSession = Depends(get_session),
):
    """V2 Contract Section 2 deletion barrier row-lock check."""
    established = await check_and_establish_delete_barrier(session, book_uid, body.catalog_version)
    if not established:
        return JSONResponse(
            status_code=409,
            content={"message": "Book is referenced by a listing", "error_code": "book_has_listings"},
        )
    return {"status": "BarrierEstablished", "book_uid": str(book_uid)}


@internal_trade_router.post("/projections/rebuild")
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


@internal_trade_router.get("/projections/reconcile")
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
