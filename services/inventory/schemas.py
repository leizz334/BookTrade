"""Pydantic schemas for Inventory Service (listings, M3 public flash views, internal reservation RPC)."""

from dataclasses import dataclass
from datetime import date, datetime
from typing import Annotated, Literal
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, StringConstraints, field_validator, model_validator

from .models import FlashActivityStatus, FlashRequestStatus, ListingStatus, ReservationStatus

MAX_LISTING_PAGE = 10_000
MAX_INTEGER = 2_147_483_647

PriceCents = Annotated[int, Field(strict=True, gt=0, le=MAX_INTEGER)]
InitialStock = Annotated[int, Field(strict=True, ge=0, le=MAX_INTEGER)]
ListingCondition = Annotated[
    str, StringConstraints(strip_whitespace=True, min_length=1, max_length=32, pattern=r"^[^\x00]+$")
]
DatePrecision = Literal["day", "month", "year"]
ListingSort = Literal["latest", "price_asc", "price_desc"]


class BookProjectionModel(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    uid: UUID
    title: str
    author: str
    publisher: str
    published_date: date
    published_date_precision: DatePrecision = "day"
    page_count: int | None = None
    language: str
    isbn: str | None = None
    description: str | None = None
    cover_url: str | None = None
    created_at: datetime | None = None
    update_at: datetime | None = None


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
    book: BookProjectionModel
    seller_username: str


class PublicListingPage(BaseModel):
    items: list[PublicListingModel]
    page: int
    page_size: int
    has_next: bool


class FlashActivityCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    listing_uid: UUID
    admission_mode: Literal["REDIS", "PG_TEST"] = "REDIS"
    price_cents: PriceCents
    quota: Annotated[int, Field(strict=True, gt=0, le=MAX_INTEGER)]
    starts_at: AwareDatetime
    ends_at: AwareDatetime

    @model_validator(mode="after")
    def valid_window(self):
        if self.starts_at >= self.ends_at:
            raise ValueError("starts_at must be before ends_at")
        return self


class FlashActivityView(FlashActivityCreate):
    model_config = ConfigDict(from_attributes=True)

    uid: UUID
    generation: int
    status: FlashActivityStatus
    available: int
    reserved: int
    sold: int
    returned: int


class FlashActivityPublicView(FlashActivityView):
    listing: PublicListingModel
    server_time: AwareDatetime


class FlashActivityPage(BaseModel):
    items: list[FlashActivityPublicView]
    has_next: bool


class FlashPurchase(BaseModel):
    model_config = ConfigDict(extra="forbid")

    quantity: Annotated[int, Field(strict=True, ge=1, le=1)] = 1
    expected_price_cents: PriceCents | None = None


class FlashResult(BaseModel):
    request_id: str
    status: FlashRequestStatus
    order_uid: UUID | None = None
    failure_code: str | None = None


class FlashCapabilities(BaseModel):
    test_purchases: bool


class DeleteBarrierRequest(BaseModel):
    catalog_version: int = Field(ge=1)


# ---- Internal Reservation RPC Schemas (Order -> Inventory) ----


class ReserveStockRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    reservation_id: UUID
    order_uid: UUID
    buyer_uid: UUID
    listing_uid: UUID
    quantity: Annotated[int, Field(strict=True, gt=0, le=MAX_INTEGER)]


class ReservationSnapshotModel(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    reservation_id: UUID
    order_uid: UUID
    buyer_uid: UUID
    listing_uid: UUID
    activity_uid: UUID | None = None
    generation: int | None = None
    quantity: int
    unit_price_cents: int
    total_cents: int
    book_uid: UUID
    seller_uid: UUID
    book_title: str
    status: ReservationStatus
    cancel_tombstone: bool = False
    failure_code: str | None = None
    created_at: datetime
    updated_at: datetime
    settled_at: datetime | None = None
