"""Minimal read projections (seller_projection, book_catalog_projection) for compat_db."""

from __future__ import annotations

from datetime import date, datetime
from uuid import UUID

from sqlalchemy import BigInteger, Boolean, Date, DateTime, Integer, String, Text, func, text
import sqlalchemy.dialects.postgresql as pg
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

from bt_common.errors import BookNotFound, UpstreamUnavailable
from bt_common.http_client import InternalClientError, InternalHTTPClient, TimeoutProfile


class CompatProjectionBase(DeclarativeBase):
    pass


class SellerProjection(CompatProjectionBase):
    __tablename__ = "seller_projection"

    user_uid: Mapped[UUID] = mapped_column(pg.UUID(as_uuid=True), primary_key=True)
    username: Mapped[str] = mapped_column(String, nullable=False)
    is_verified: Mapped[bool] = mapped_column(Boolean, nullable=False, server_default=text("true"), default=True)
    source_version: Mapped[int] = mapped_column(BigInteger, nullable=False, server_default=text("1"), default=1)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())


class BookCatalogProjection(CompatProjectionBase):
    __tablename__ = "book_catalog_projection"

    book_uid: Mapped[UUID] = mapped_column(pg.UUID(as_uuid=True), primary_key=True)
    title: Mapped[str] = mapped_column(String, nullable=False)
    author: Mapped[str] = mapped_column(String, nullable=False)
    isbn: Mapped[str | None] = mapped_column(String(32), nullable=True)
    publisher: Mapped[str] = mapped_column(String, nullable=False)
    published_date: Mapped[date] = mapped_column(Date, nullable=False)
    published_date_precision: Mapped[str] = mapped_column(String(8), nullable=False, server_default=text("'day'"), default="day")
    page_count: Mapped[int | None] = mapped_column(Integer, nullable=True)
    language: Mapped[str] = mapped_column(String, nullable=False)
    description: Mapped[str | None] = mapped_column(Text, nullable=True)
    cover_url: Mapped[str | None] = mapped_column(String(512), nullable=True)
    owner_uid: Mapped[UUID | None] = mapped_column(pg.UUID(as_uuid=True), nullable=True)
    source_version: Mapped[int] = mapped_column(BigInteger, nullable=False, server_default=text("0"), default=0)
    deletion_barrier: Mapped[bool] = mapped_column(Boolean, nullable=False, server_default=text("false"), default=False)
    deleted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at: Mapped[datetime | None] = mapped_column(pg.TIMESTAMP, nullable=True)
    update_at: Mapped[datetime | None] = mapped_column(pg.TIMESTAMP, nullable=True)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())


async def fetch_seller_snapshot(auth_client: InternalHTTPClient, user_uid: UUID) -> dict:
    try:
        resp = await auth_client.get(
            f"/internal/v1/auth/users/{user_uid}/status",
            timeout=TimeoutProfile(connect=0.3, read=0.8, write=0.5, pool=0.5),
            retries=1,
        )
    except InternalClientError as exc:
        raise UpstreamUnavailable("Auth service temporarily unavailable", "auth_unavailable") from exc
    if resp.status_code != 200:
        raise UpstreamUnavailable("Auth service temporarily unavailable", "auth_unavailable")
    return resp.json()


async def upsert_seller_projection(session: AsyncSession, snapshot: dict) -> None:
    table = SellerProjection.__table__
    stmt = insert(table).values(
        user_uid=UUID(str(snapshot["uid"])),
        username=snapshot["username"],
        is_verified=bool(snapshot["is_verified"]),
        source_version=int(snapshot["profile_version"]),
        updated_at=func.clock_timestamp(),
    )
    stmt = stmt.on_conflict_do_update(
        index_elements=[table.c.user_uid],
        set_={
            "username": stmt.excluded.username,
            "is_verified": stmt.excluded.is_verified,
            "source_version": stmt.excluded.source_version,
            "updated_at": func.clock_timestamp(),
        },
        where=stmt.excluded.source_version > table.c.source_version,
    )
    await session.execute(stmt)


async def fetch_book_snapshot(catalog_client: InternalHTTPClient, book_uid: UUID) -> dict:
    try:
        resp = await catalog_client.get(
            f"/internal/v1/catalog/books/{book_uid}",
            timeout=TimeoutProfile(connect=0.3, read=0.8, write=0.5, pool=0.5),
            retries=1,
        )
    except InternalClientError as exc:
        raise UpstreamUnavailable("Catalog service temporarily unavailable", "catalog_unavailable") from exc
    if resp.status_code == 404:
        raise BookNotFound()
    if resp.status_code != 200:
        raise UpstreamUnavailable("Catalog service temporarily unavailable", "catalog_unavailable")
    return resp.json()


async def upsert_book_projection(session: AsyncSession, snapshot: dict) -> None:
    table = BookCatalogProjection.__table__
    pub_date = snapshot["published_date"]
    if isinstance(pub_date, str):
        pub_date = date.fromisoformat(pub_date)
    created_at = snapshot.get("created_at")
    if isinstance(created_at, str):
        created_at = datetime.fromisoformat(created_at).replace(tzinfo=None)
    update_at = snapshot.get("update_at")
    if isinstance(update_at, str):
        update_at = datetime.fromisoformat(update_at).replace(tzinfo=None)
    owner_uid = snapshot.get("user_uid")
    stmt = insert(table).values(
        book_uid=UUID(str(snapshot["uid"])),
        title=snapshot["title"],
        author=snapshot["author"],
        isbn=snapshot.get("isbn"),
        publisher=snapshot["publisher"],
        published_date=pub_date,
        published_date_precision=snapshot.get("published_date_precision", "day"),
        page_count=snapshot.get("page_count"),
        language=snapshot["language"],
        description=snapshot.get("description"),
        cover_url=snapshot.get("cover_url"),
        owner_uid=UUID(str(owner_uid)) if owner_uid else None,
        source_version=int(snapshot.get("catalog_version", 1)),
        deletion_barrier=False,
        deleted_at=None,
        created_at=created_at,
        update_at=update_at,
        updated_at=func.clock_timestamp(),
    )
    stmt = stmt.on_conflict_do_update(
        index_elements=[table.c.book_uid],
        set_={
            "title": stmt.excluded.title,
            "author": stmt.excluded.author,
            "isbn": stmt.excluded.isbn,
            "publisher": stmt.excluded.publisher,
            "published_date": stmt.excluded.published_date,
            "published_date_precision": stmt.excluded.published_date_precision,
            "page_count": stmt.excluded.page_count,
            "language": stmt.excluded.language,
            "description": stmt.excluded.description,
            "cover_url": stmt.excluded.cover_url,
            "owner_uid": stmt.excluded.owner_uid,
            "source_version": stmt.excluded.source_version,
            "created_at": stmt.excluded.created_at,
            "update_at": stmt.excluded.update_at,
            "updated_at": func.clock_timestamp(),
        },
        where=(stmt.excluded.source_version > table.c.source_version) & (table.c.deletion_barrier.is_(False)),
    )
    await session.execute(stmt)
