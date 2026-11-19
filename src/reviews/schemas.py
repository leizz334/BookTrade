from datetime import datetime
from typing import Annotated
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, StringConstraints, model_validator

Rating = Annotated[int, Field(strict=True, ge=1, le=5)]
ReviewText = Annotated[
    str, StringConstraints(strip_whitespace=True, min_length=1, max_length=2000, pattern=r"^[^\x00]+$")
]


class ReviewModel(BaseModel):
    uid: UUID
    rating: int
    review_text: str
    user_uid: UUID | None
    book_uid: UUID | None
    created_at: datetime | None
    update_at: datetime | None


class ReviewCreateModel(BaseModel):
    model_config = ConfigDict(extra="forbid")

    rating: Rating
    review_text: ReviewText


class ReviewUpdateModel(BaseModel):
    model_config = ConfigDict(extra="forbid")

    rating: Rating | None = None
    review_text: ReviewText | None = None

    @model_validator(mode="after")
    def require_changes(self):
        if not self.model_fields_set or any(getattr(self, field) is None for field in self.model_fields_set):
            raise ValueError("Provide at least one review field, and omit fields that should remain unchanged")
        return self
