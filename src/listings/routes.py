from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Query, status
from sqlmodel.ext.asyncio.session import AsyncSession

from src.auth.dependencies import RoleChecker, get_current_user
from src.db.main import get_session
from src.db.models import Listing, User

from .schemas import (
    MAX_INTEGER,
    MAX_LISTING_PAGE,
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
from .service import ListingService


listing_router = APIRouter()
listing_service = ListingService()
seller_roles = Depends(RoleChecker(["user", "admin"]))
Session = Annotated[AsyncSession, Depends(get_session)]
Actor = Annotated[User, Depends(get_current_user)]


def public_listing_query(
    page: Annotated[int, Query(ge=1, le=MAX_LISTING_PAGE)] = 1,
    page_size: Annotated[int, Query(ge=1, le=100)] = 20,
    book_uid: UUID | None = None,
    q: Annotated[str | None, Query(max_length=100, pattern=r"^[^\x00]*[^\x00\s\x1c-\x1f][^\x00]*$")] = None,
    in_stock: bool | None = None,
    max_price_cents: Annotated[int | None, Query(gt=0, le=MAX_INTEGER)] = None,
    sort: ListingSort = "latest",
) -> PublicListingQuery:
    return PublicListingQuery(page, page_size, book_uid, q.strip() if q else None, in_stock, max_price_cents, sort)


@listing_router.get("/", response_model=PublicListingPage)
async def browse_listings(session: Session, query: Annotated[PublicListingQuery, Depends(public_listing_query)]):
    return await listing_service.get_public_page(query, session)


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


@listing_router.get("/{listing_uid}", response_model=PublicListingModel | ListingModel)
async def get_listing(listing_uid: UUID, session: Session, include_context: bool = False):
    if include_context:
        return await listing_service.get_public_listing(listing_uid, session)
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
