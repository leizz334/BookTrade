"""Pydantic schemas for Order Service (preserves existing Order/Payment contracts + 202 PROCESSING view)."""

from datetime import datetime
from typing import Annotated, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field

from .models import OrderStatus, OrderViewStatus, SagaKind, SagaStatus, SagaStep, SettlementState

MAX_ORDER_PAGE = 10_000
MAX_INTEGER = 2_147_483_647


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
    status: OrderViewStatus
    created_at: datetime
    update_at: datetime
    expires_at: datetime | None = None
    item: OrderItemModel | None = None
    failure_code: str | None = None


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


class SagaOperationView(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    saga_id: UUID
    order_uid: UUID
    reservation_id: UUID
    kind: SagaKind
    buyer_uid: UUID
    listing_uid: UUID
    quantity: int
    status: SagaStatus
    step: SagaStep
    settlement_state: SettlementState
    failure_code: str | None = None
    attempts: int
    last_error: str | None = None
    created_at: datetime
    updated_at: datetime
