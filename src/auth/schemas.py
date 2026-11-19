import uuid
from datetime import datetime
from typing import Annotated

from pydantic import AfterValidator, BaseModel, EmailStr, Field, StringConstraints

from src.books.schemas import Book
from src.reviews.schemas import ReviewModel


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


class UserCreateModel(BaseModel):
    first_name: AccountName
    last_name: AccountName
    username: Username
    email: AccountEmail
    password: NewPassword


class UserModel(BaseModel):
    uid: uuid.UUID
    username: str
    email: str
    first_name: str
    last_name: str
    is_verified: bool
    created_at: datetime
    update_at: datetime


class UserBooksModel(UserModel):
    books: list[Book]
    reviews: list[ReviewModel]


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
