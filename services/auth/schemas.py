"""Pydantic request/response schemas for Auth Service (preserving external API contract)."""

from datetime import date, datetime
from typing import Annotated, Literal
import uuid

from pydantic import AfterValidator, BaseModel, ConfigDict, EmailStr, Field, StringConstraints, model_validator


def validate_password_length(password: str) -> str:
    if len(password.encode("utf-8")) > 72 or not password.strip() or "\x00" in password:
        raise ValueError("Password must contain nonblank text and use at most 72 UTF-8 bytes")
    return password


AccountEmail = Annotated[EmailStr, AfterValidator(str.lower)]
AccountName = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=25)]
NewPassword = Annotated[str, Field(min_length=8), AfterValidator(validate_password_length)]
ExistingPassword = Annotated[str, Field(min_length=6, max_length=4096)]
StoredAccountEmail = Annotated[str, StringConstraints(strip_whitespace=True, to_lower=True, max_length=254)]
Username = Annotated[
    str, StringConstraints(strip_whitespace=True, to_lower=True, pattern=r"^[A-Za-z0-9_]{1,8}$")
]
AllowedRole = Literal["user", "admin", "viewer", "suspended"]


class BookSummaryModel(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    uid: uuid.UUID
    title: str
    author: str
    publisher: str
    published_date: date
    published_date_precision: Literal["day", "month", "year"] = "day"
    page_count: int | None = None
    language: str
    isbn: str | None = None
    description: str | None = None
    cover_url: str | None = None
    created_at: datetime | None = None
    update_at: datetime | None = None


class ReviewSummaryModel(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    uid: uuid.UUID
    rating: int
    review_text: str
    user_uid: uuid.UUID | None = None
    book_uid: uuid.UUID | None = None
    created_at: datetime | None = None
    update_at: datetime | None = None


class UserContributionsResponse(BaseModel):
    books: list[BookSummaryModel] = Field(default_factory=list)
    reviews: list[ReviewSummaryModel] = Field(default_factory=list)


class UserCreateModel(BaseModel):
    first_name: AccountName
    last_name: AccountName
    username: Username
    email: AccountEmail
    password: NewPassword


class UserModel(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    uid: uuid.UUID
    username: str
    email: str
    first_name: str
    last_name: str
    is_verified: bool
    created_at: datetime
    update_at: datetime


class UserBooksModel(UserModel):
    books: list[BookSummaryModel]
    reviews: list[ReviewSummaryModel]


class SignupResponse(BaseModel):
    message: str
    user: UserModel


class UserLoginModel(BaseModel):
    email: StoredAccountEmail
    password: ExistingPassword


class ResendVerificationModel(UserLoginModel):
    email: AccountEmail


class EmailModel(BaseModel):
    addresses: list[str]


class PasswordResetRequestModel(BaseModel):
    email: AccountEmail


class PasswordResetConfirmModel(BaseModel):
    new_password: NewPassword
    confirm_new_password: NewPassword


class UserSecurityUpdateModel(BaseModel):
    model_config = ConfigDict(extra="forbid")

    role: AllowedRole | None = None
    is_active: bool | None = None
    is_verified: bool | None = None

    @model_validator(mode="after")
    def require_at_least_one_field(self):
        if not self.model_fields_set or all(getattr(self, f) is None for f in self.model_fields_set):
            raise ValueError("Provide at least one security field to update")
        return self


class InternalUserStatusModel(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    uid: uuid.UUID
    username: str
    email: str
    role: str
    is_verified: bool
    is_active: bool
    security_version: int
    profile_version: int
