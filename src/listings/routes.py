from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Query, status
from sqlmodel.ext.asyncio.session import AsyncSession

from src.auth.dependencies import RoleChecker, get_current_user
from src.db.main import get_session
from src.db.models import Listing, User

from .schemas import (
    MAX_LISTING_PAGE,
    ListingCreateModel,
    ListingModel,
    ListingPage,
    ListingPriceModel,
    StockAdjustmentModel,
    StockRestockModel,
)
from .service import ListingService


listing_router = APIRouter()
listing_service = ListingService()
seller_roles = Depends(RoleChecker(["user", "admin"]))
Session = Annotated[AsyncSession, Depends(get_session)]
Actor = Annotated[User, Depends(get_current_user)]


@listing_router.post(
    "/", response_model=ListingModel, status_code=status.HTTP_201_CREATED, dependencies=[seller_roles],
)
async def create_listing(data: ListingCreateModel, session: Session, actor: Actor) -> Listing:
    return await listing_service.create_listing(data, session, actor=actor)


@listing_router.get("/me", response_model=ListingPage, dependencies=[seller_roles])
async def get_my_listings(
    session: Session,
    actor: Actor,
    page: Annotated[int, Query(ge=1, le=MAX_LISTING_PAGE)] = 1,
    page_size: Annotated[int, Query(ge=1, le=100)] = 20,
) -> ListingPage:
    return await listing_service.get_seller_listings(actor.uid, page, page_size, session)


@listing_router.get("/{listing_uid}", response_model=ListingModel)
async def get_listing(listing_uid: UUID, session: Session) -> Listing:
    return await listing_service.get_active_listing(listing_uid, session)


@listing_router.patch("/{listing_uid}", response_model=ListingModel, dependencies=[seller_roles])
async def update_listing_price(
    listing_uid: UUID, data: ListingPriceModel, session: Session, actor: Actor,
) -> Listing:
    return await listing_service.update_price(listing_uid, data, session, actor=actor)


@listing_router.post(
    "/{listing_uid}/deactivate", response_model=ListingModel, dependencies=[seller_roles],
)
async def deactivate_listing(listing_uid: UUID, session: Session, actor: Actor) -> Listing:
    return await listing_service.deactivate(listing_uid, session, actor=actor)



@listing_router.post(
    "/{listing_uid}/stock/restock", response_model=ListingModel, dependencies=[seller_roles],
)
async def restock_listing(
    listing_uid: UUID, data: StockRestockModel, session: Session, actor: Actor,
) -> Listing:
    return await listing_service.adjust_stock(listing_uid, data.quantity, session, actor=actor)


@listing_router.patch(
    "/{listing_uid}/stock", response_model=ListingModel, dependencies=[seller_roles],
)
async def adjust_listing_stock(
    listing_uid: UUID, data: StockAdjustmentModel, session: Session, actor: Actor,
) -> Listing:
    return await listing_service.adjust_stock(listing_uid, data.delta, session, actor=actor)
