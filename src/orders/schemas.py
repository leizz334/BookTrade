from datetime import datetime
from typing import Annotated
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field

from src.db.models import OrderStatus
from src.listings.schemas import MAX_INTEGER


MAX_ORDER_PAGE = 10_000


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
