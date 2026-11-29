import re
from dataclasses import dataclass
from datetime import date, datetime
from typing import Annotated, Literal
from uuid import UUID

from pydantic import BaseModel, BeforeValidator, ConfigDict, Field, StringConstraints, model_validator

from src.reviews.schemas import ReviewModel
from src.tags.schemas import TagModel

MAX_BOOK_PAGE = 10_000
BookText = Annotated[
    str, StringConstraints(strip_whitespace=True, min_length=1, max_length=255, pattern=r"^[^\x00]+$")
]
Language = Annotated[
    str, StringConstraints(strip_whitespace=True, min_length=1, max_length=35, pattern=r"^[^\x00]+$")
]
PageCount = Annotated[int, Field(strict=True, gt=0, le=2_147_483_647)]


def require_calendar_date(value: object) -> object:
    if type(value) is date or (isinstance(value, str) and re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value)):
        return value
    raise ValueError("Provide a calendar date in YYYY-MM-DD format")


BookDate = Annotated[date, BeforeValidator(require_calendar_date)]


class Book(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    uid: UUID
    title: str
    author: str
    publisher: str
    published_date: date
    page_count: int
    language: str
    created_at: datetime | None
    update_at: datetime | None


class BookDetailModel(Book):
    reviews: list[ReviewModel]
    tags: list[TagModel]


class BookCreateModel(BaseModel):
    model_config = ConfigDict(extra="forbid")

    title: BookText
    author: BookText
    publisher: BookText
    published_date: BookDate
    page_count: PageCount
    language: Language


class BookUpdateModel(BaseModel):
    model_config = ConfigDict(extra="forbid")

    title: BookText | None = None
    author: BookText | None = None
    publisher: BookText | None = None
    published_date: BookDate | None = None
    page_count: PageCount | None = None
    language: Language | None = None

    @model_validator(mode="after")
    def require_changes(self):
        if not self.model_fields_set or any(getattr(self, field) is None for field in self.model_fields_set):
            raise ValueError("Provide at least one book field, and omit fields that should remain unchanged")
        return self


@dataclass(frozen=True)
class BookBrowseQuery:
    page: int = 1
    page_size: int = 20
    q: str | None = None
    author: str | None = None
    language: str | None = None

    @property
    def offset(self) -> int:
        return (self.page - 1) * self.page_size


class BookPage(BaseModel):
    items: list[Book]
    page: int
    page_size: int
    has_next: bool


class PopularBook(BaseModel):
    book: BookDetailModel
    score: int


class PopularBooks(BaseModel):
    window: Literal["day", "week"]
    starts_at: datetime
    ends_at: datetime
    available: bool
    items: list[PopularBook]
