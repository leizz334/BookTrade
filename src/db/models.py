import uuid
from datetime import date, datetime
from enum import StrEnum
from typing import List, Optional

import sqlalchemy.dialects.postgresql as pg
from sqlalchemy import CheckConstraint, DateTime, ForeignKey, Index, Integer, func, text
from sqlmodel import Column, Field, Relationship, SQLModel


# Unicode White_Space, matching Pydantic's strip_whitespace for tag names.
TAG_NAME_WHITESPACE_SQL = r"U&'\0009\000A\000B\000C\000D\0020\0085\00A0\1680\2000\2001\2002\2003\2004\2005\2006\2007\2008\2009\200A\2028\2029\202F\205F\3000'"


class User(SQLModel, table=True):
    __tablename__ = "users"
    __table_args__ = (
        Index("uq_users_email_normalized", text("lower(btrim(email))"), unique=True),
        Index("uq_users_username_normalized", text("lower(btrim(username))"), unique=True),
    )
    uid: uuid.UUID = Field(
        sa_column=Column(pg.UUID, nullable=False, primary_key=True, default=uuid.uuid4)
    )
    username: str
    email: str
    first_name: str
    last_name: str
    role: str = Field(
        sa_column=Column(pg.VARCHAR, nullable=False, server_default="user")
    )
    is_verified: bool = Field(default=False)
    password_hash: str = Field(
        sa_column=Column(pg.VARCHAR, nullable=False), exclude=True
    )
    created_at: datetime = Field(sa_column=Column(pg.TIMESTAMP, default=datetime.now))
    update_at: datetime = Field(sa_column=Column(pg.TIMESTAMP, default=datetime.now))
    books: List["Book"] = Relationship(
        back_populates="user", sa_relationship_kwargs={"lazy": "selectin"}
    )
    reviews: List["Review"] = Relationship(
        back_populates="user", sa_relationship_kwargs={"lazy": "selectin"}
    )

    def __repr__(self):
        return f"<User {self.username}>"


class BookTag(SQLModel, table=True):
    book_id: uuid.UUID = Field(sa_column=Column(pg.UUID, ForeignKey("books.uid", ondelete="CASCADE"), primary_key=True))
    tag_id: uuid.UUID = Field(sa_column=Column(pg.UUID, ForeignKey("tags.uid", ondelete="CASCADE"), primary_key=True))


class Tag(SQLModel, table=True):
    __tablename__ = "tags"
    __table_args__ = (Index("uq_tags_name_normalized", text(f"lower(btrim(name, {TAG_NAME_WHITESPACE_SQL}))"), unique=True),)
    uid: uuid.UUID = Field(
        sa_column=Column(pg.UUID, nullable=False, primary_key=True, default=uuid.uuid4)
    )
    name: str = Field(sa_column=Column(pg.VARCHAR, nullable=False))
    created_at: datetime = Field(sa_column=Column(pg.TIMESTAMP, default=datetime.now))
    books: List["Book"] = Relationship(
        link_model=BookTag,
        back_populates="tags",
        sa_relationship_kwargs={"lazy": "selectin"},
    )

    def __repr__(self) -> str:
        return f"<Tag {self.name}>"


class Book(SQLModel, table=True):
    __tablename__ = "books"
    uid: uuid.UUID = Field(
        sa_column=Column(pg.UUID, nullable=False, primary_key=True, default=uuid.uuid4)
    )
    title: str
    author: str
    publisher: str
    published_date: date
    page_count: int
    language: str
    user_uid: Optional[uuid.UUID] = Field(default=None, foreign_key="users.uid")
    created_at: datetime = Field(sa_column=Column(pg.TIMESTAMP, default=datetime.now))
    update_at: datetime = Field(sa_column=Column(pg.TIMESTAMP, default=datetime.now))
    user: Optional[User] = Relationship(back_populates="books")
    reviews: List["Review"] = Relationship(
        back_populates="book", sa_relationship_kwargs={"lazy": "selectin", "passive_deletes": "all"}
    )
    tags: List[Tag] = Relationship(
        link_model=BookTag,
        back_populates="books",
        sa_relationship_kwargs={"lazy": "selectin"},
    )

    def __repr__(self):
        return f"<Book {self.title}>"


class Review(SQLModel, table=True):
    __tablename__ = "reviews"
    uid: uuid.UUID = Field(
        sa_column=Column(pg.UUID, nullable=False, primary_key=True, default=uuid.uuid4)
    )
    rating: int = Field(ge=1, le=5)
    review_text: str = Field(sa_column=Column(pg.VARCHAR, nullable=False))
    user_uid: Optional[uuid.UUID] = Field(default=None, foreign_key="users.uid")
    book_uid: Optional[uuid.UUID] = Field(
        default=None, sa_column=Column(pg.UUID, ForeignKey("books.uid", ondelete="CASCADE"), nullable=True)
    )
    created_at: datetime = Field(sa_column=Column(pg.TIMESTAMP, default=datetime.now))
    update_at: datetime = Field(sa_column=Column(pg.TIMESTAMP, default=datetime.now))
    user: Optional[User] = Relationship(back_populates="reviews")
    book: Optional[Book] = Relationship(back_populates="reviews")

    def __repr__(self):
        return f"<Review for book {self.book_uid} by user {self.user_uid}>"



class ListingStatus(StrEnum):
    ACTIVE = "ACTIVE"
    INACTIVE = "INACTIVE"


class Listing(SQLModel, table=True):
    __tablename__ = "listings"
    __table_args__ = (
        CheckConstraint("price_cents > 0", name="ck_listings_price_positive"),
        CheckConstraint("stock >= 0", name="ck_listings_stock_nonnegative"),
        CheckConstraint("status IN ('ACTIVE', 'INACTIVE')", name="ck_listings_status"),
        Index(
            "uq_listings_active_seller_book", "seller_uid", "book_uid", unique=True,
            postgresql_where=text("status = 'ACTIVE'"),
        ),
        Index("ix_listings_seller_created_uid", "seller_uid", "created_at", "uid"),
        Index("ix_listings_book_uid", "book_uid"),
    )

    uid: uuid.UUID = Field(
        sa_column=Column(pg.UUID, nullable=False, primary_key=True, default=uuid.uuid4)
    )
    book_uid: uuid.UUID = Field(
        sa_column=Column(
            pg.UUID, ForeignKey("books.uid", name="fk_listings_book", ondelete="RESTRICT"), nullable=False
        )
    )
    seller_uid: uuid.UUID = Field(
        sa_column=Column(
            pg.UUID, ForeignKey("users.uid", name="fk_listings_seller", ondelete="RESTRICT"), nullable=False
        )
    )
    price_cents: int
    stock: int = Field(default=0, sa_column=Column(Integer, nullable=False, server_default="0"))
    status: str = Field(
        default=ListingStatus.ACTIVE,
        sa_column=Column(pg.VARCHAR, nullable=False, server_default=ListingStatus.ACTIVE),
    )
    created_at: datetime = Field(
        sa_column=Column(DateTime(timezone=True), nullable=False, server_default=func.now())
    )
    update_at: datetime = Field(
        sa_column=Column(DateTime(timezone=True), nullable=False, server_default=func.now())
    )
