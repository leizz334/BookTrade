"""Pydantic request/response schemas for Trade Service (100% OpenAPI parity with monolith)."""

from dataclasses import dataclass
from datetime import date, datetime
from typing import Annotated, Literal
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, StringConstraints, field_validator, model_validator

from .models import FlashActivityStatus, FlashRequestStatus, ListingStatus, OrderStatus

MAX_LISTING_PAGE = 10_000
MAX_ORDER_PAGE = 10_000
MAX_INTEGER = 2_147_483_647

PriceCents = Annotated[int, Field(strict=True, gt=0, le=MAX_INTEGER)]
InitialStock = Annotated[int, Field(strict=True, ge=0, le=MAX_INTEGER)]
ListingCondition = Annotated[
    str, StringConstraints(strip_whitespace=True, min_length=1, max_length=32, pattern=r"^[^\x00]+$")
]
DatePrecision = Literal["day", "month", "year"]
ListingSort = Literal["latest", "price_asc", "price_desc"]


# ---- Book projection read model (matches monolith Book schema) ----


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


# ---- Listings ----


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


# ---- Orders & Payments ----


class OrderCreateModel(BaseModel):
    model_config = ConfigDict(extra="forbid")

    listing_uid: UUID
    quantity: Annotated[int, Field(strict=True, gt=0, le=MAX_INTEGER)]


class OrderItemModel(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    listing_uid: UUID
    book_uid: UUID
    seller_uid: UUID
    book_title: str
    unit_price_cents: int
    quantity: int
    total_cents: int


class OrderModel(BaseModel):
    uid: UUID
    buyer_uid: UUID
    flash_activity_uid: UUID | None = None
    status: OrderStatus
    created_at: datetime
    update_at: datetime
    expires_at: datetime
    item: OrderItemModel


class OrderPage(BaseModel):
    items: list[OrderModel]
    page: int
    page_size: int
    has_next: bool


class SimulatedPaymentModel(BaseModel):
    model_config = ConfigDict(extra="forbid")

    order_uid: UUID
    txn_id: Annotated[str, Field(min_length=1, max_length=128, pattern=r"^[A-Za-z0-9_.-]+$")]
    amount_cents: Annotated[int, Field(strict=True, gt=0, le=MAX_INTEGER**2)]


class PaymentReceipt(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    order_uid: UUID
    txn_id: str
    amount_cents: int
    paid_at: datetime
    status: Literal[OrderStatus.PAID] = OrderStatus.PAID


# ---- Flash Sales ----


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


# ---- Internal Deletion Barrier ----


class DeleteBarrierRequest(BaseModel):
    catalog_version: int = Field(ge=1)
