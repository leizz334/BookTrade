from datetime import datetime
from typing import Annotated
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field

from src.db.models import ListingStatus


MAX_LISTING_PAGE = 10_000
MAX_INTEGER = 2_147_483_647
PriceCents = Annotated[int, Field(strict=True, gt=0, le=MAX_INTEGER)]


class ListingCreateModel(BaseModel):
    model_config = ConfigDict(extra="forbid")

    book_uid: UUID
    price_cents: PriceCents


class ListingPriceModel(BaseModel):
    model_config = ConfigDict(extra="forbid")

    price_cents: PriceCents


class ListingModel(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    uid: UUID
    book_uid: UUID
    seller_uid: UUID
    price_cents: int
    status: ListingStatus
    created_at: datetime
    update_at: datetime


class ListingPage(BaseModel):
    items: list[ListingModel]
    page: int
    page_size: int
    has_next: bool
