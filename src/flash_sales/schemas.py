from typing import Annotated, Literal
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, model_validator

from src.db.models import FlashActivityStatus, FlashRequestStatus
from src.listings.schemas import PriceCents, PublicListingModel


class FlashActivityCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    listing_uid: UUID
    admission_mode: Literal["REDIS", "PG_TEST"] = "REDIS"
    price_cents: PriceCents
    quota: Annotated[int, Field(strict=True, gt=0, le=2_147_483_647)]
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
    # A client may protect itself against a stale offer; the charge still uses PG's snapshot.
    expected_price_cents: PriceCents | None = None


class FlashResult(BaseModel):
    request_id: str
    status: FlashRequestStatus
    order_uid: UUID | None = None
    failure_code: str | None = None


class FlashCapabilities(BaseModel):
    test_purchases: bool
