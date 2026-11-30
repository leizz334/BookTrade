from dataclasses import dataclass
from datetime import datetime
from typing import Annotated, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, StringConstraints, field_validator

from src.books.schemas import Book
from src.db.models import ListingStatus


MAX_LISTING_PAGE = 10_000
MAX_INTEGER = 2_147_483_647
PriceCents = Annotated[int, Field(strict=True, gt=0, le=MAX_INTEGER)]
InitialStock = Annotated[int, Field(strict=True, ge=0, le=MAX_INTEGER)]
ListingCondition = Annotated[
    str, StringConstraints(strip_whitespace=True, min_length=1, max_length=32, pattern=r"^[^\x00]+$")
]


class ListingCreateModel(BaseModel):
    model_config = ConfigDict(extra="forbid")

    book_uid: UUID
    price_cents: PriceCents
    stock: InitialStock = 0
    condition: ListingCondition | None = None


class ListingPriceModel(BaseModel):
    model_config = ConfigDict(extra="forbid")

    price_cents: PriceCents


class StockRestockModel(BaseModel):
    model_config = ConfigDict(extra="forbid")

    quantity: Annotated[int, Field(strict=True, gt=0, le=MAX_INTEGER)]


class StockAdjustmentModel(BaseModel):
    model_config = ConfigDict(extra="forbid")

    delta: Annotated[int, Field(strict=True, ge=-MAX_INTEGER, le=MAX_INTEGER)]

    @field_validator("delta")
    @classmethod
    def require_change(cls, delta: int) -> int:
        if delta == 0:
            raise ValueError("Stock adjustment must be nonzero")
        return delta


class ListingModel(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    uid: UUID
    book_uid: UUID
    seller_uid: UUID
    price_cents: int
    condition: str | None = None
    stock: int
    status: ListingStatus
    created_at: datetime
    update_at: datetime


class ListingPage(BaseModel):
    items: list[ListingModel]
    page: int
    page_size: int
    has_next: bool



ListingSort = Literal["latest", "price_asc", "price_desc"]


@dataclass(frozen=True)
class PublicListingQuery:
    page: int
    page_size: int
    book_uid: UUID | None
    q: str | None
    in_stock: bool | None
    max_price_cents: int | None
    sort: ListingSort


class PublicListingModel(ListingModel):
    book: Book
    seller_username: str


class PublicListingPage(BaseModel):
    items: list[PublicListingModel]
    page: int
    page_size: int
    has_next: bool
