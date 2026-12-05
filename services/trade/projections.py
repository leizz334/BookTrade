"""Versioned read projections, event handlers, deletion barrier, rebuild & reconciliation for Trade Service."""

from __future__ import annotations

from datetime import date, datetime
import hashlib
import json
from typing import Any
from uuid import UUID

from sqlalchemy import delete, func, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from bt_common.errors import BookNotFound, UpstreamUnavailable
from bt_common.http_client import InternalClientError, InternalHTTPClient, TimeoutProfile
from bt_common.messaging import (
    ROUTING_BOOK_DELETED,
    ROUTING_BOOK_UPSERTED,
    ROUTING_USER_UPSERTED,
    MessageEnvelope,
    PermanentMessageError,
)
from bt_common.telemetry import emit

from .models import BookCatalogProjection, SellerProjection, TradeListing
from .schemas import BookProjectionModel


def projection_to_book_model(proj: BookCatalogProjection) -> BookProjectionModel:
    return BookProjectionModel(
        uid=proj.book_uid,
        title=proj.title,
        author=proj.author,
        publisher=proj.publisher,
        published_date=proj.published_date,
        published_date_precision=proj.published_date_precision,
        page_count=proj.page_count,
        language=proj.language,
        isbn=proj.isbn,
        description=proj.description,
        cover_url=proj.cover_url,
        created_at=proj.created_at,
        update_at=proj.update_at,
    )


def _parse_date(value: Any) -> date:
    if isinstance(value, date) and not isinstance(value, datetime):
        return value
    if isinstance(value, datetime):
        return value.date()
    return date.fromisoformat(str(value))


def _parse_naive_dt(value: Any) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.replace(tzinfo=None)
    return datetime.fromisoformat(str(value)).replace(tzinfo=None)


async def upsert_book_projection(
    session: AsyncSession,
    snapshot: dict[str, Any],
    *,
    allow_equal_version: bool = False,
) -> None:
    """Monotonic version-guarded upsert of book_catalog_projection.

    - Late/out-of-order lower versions are ALWAYS ignored.
    - Active deletion_barrier=True rows are NEVER resurrected.
    - allow_equal_version=True is ONLY used by explicit authoritative rebuild to repair
      same-version corruption while still rejecting stale snapshots (v_snap < v_live).
    """
    table = BookCatalogProjection.__table__
    book_uid = UUID(str(snapshot.get("book_uid") or snapshot["uid"]))
    owner_raw = snapshot.get("owner_uid") if "owner_uid" in snapshot else snapshot.get("user_uid")
    source_version = int(snapshot.get("source_version") or snapshot.get("catalog_version") or 1)
    stmt = insert(table).values(
        book_uid=book_uid,
        title=snapshot["title"],
        author=snapshot["author"],
        isbn=snapshot.get("isbn"),
        publisher=snapshot["publisher"],
        published_date=_parse_date(snapshot["published_date"]),
        published_date_precision=snapshot.get("published_date_precision") or "day",
        page_count=snapshot.get("page_count"),
        language=snapshot["language"],
        description=snapshot.get("description"),
        cover_url=snapshot.get("cover_url"),
        owner_uid=UUID(str(owner_raw)) if owner_raw else None,
        source_version=source_version,
        deletion_barrier=False,
        deleted_at=None,
        created_at=_parse_naive_dt(snapshot.get("created_at")),
        update_at=_parse_naive_dt(snapshot.get("update_at")),
        updated_at=func.clock_timestamp(),
    )
    version_guard = (
        stmt.excluded.source_version >= table.c.source_version
        if allow_equal_version
        else stmt.excluded.source_version > table.c.source_version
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
        where=version_guard & table.c.deletion_barrier.is_(False),
    )
    await session.execute(stmt)


async def mark_book_deleted_projection(
    session: AsyncSession,
    book_uid: UUID,
    source_version: int,
) -> None:
    """Monotonically establish/retain deletion_barrier on book_catalog_projection."""
    table = BookCatalogProjection.__table__
    stmt = insert(table).values(
        book_uid=book_uid,
        title="<deleted>",
        author="<deleted>",
        publisher="<deleted>",
        published_date=date(1970, 1, 1),
        published_date_precision="day",
        language="und",
        source_version=int(source_version),
        deletion_barrier=True,
        deleted_at=func.clock_timestamp(),
        updated_at=func.clock_timestamp(),
    )
    stmt = stmt.on_conflict_do_update(
        index_elements=[table.c.book_uid],
        set_={
            "deletion_barrier": True,
            "deleted_at": func.coalesce(table.c.deleted_at, func.clock_timestamp()),
            "source_version": func.greatest(table.c.source_version, stmt.excluded.source_version),
            "updated_at": func.clock_timestamp(),
        },
    )
    await session.execute(stmt)


async def upsert_seller_projection(
    session: AsyncSession,
    snapshot: dict[str, Any],
    *,
    allow_equal_version: bool = False,
) -> None:
    """Monotonic version-guarded upsert of seller_projection."""
    table = SellerProjection.__table__
    user_uid = UUID(str(snapshot.get("user_uid") or snapshot["uid"]))
    source_version = int(snapshot.get("source_version") or snapshot.get("profile_version") or 1)
    stmt = insert(table).values(
        user_uid=user_uid,
        username=snapshot["username"],
        is_verified=bool(snapshot["is_verified"]),
        source_version=source_version,
        updated_at=func.clock_timestamp(),
    )
    version_guard = (
        stmt.excluded.source_version >= table.c.source_version
        if allow_equal_version
        else stmt.excluded.source_version > table.c.source_version
    )
    stmt = stmt.on_conflict_do_update(
        index_elements=[table.c.user_uid],
        set_={
            "username": stmt.excluded.username,
            "is_verified": stmt.excluded.is_verified,
            "source_version": stmt.excluded.source_version,
            "updated_at": func.clock_timestamp(),
        },
        where=version_guard,
    )
    await session.execute(stmt)


async def handle_projection_envelope(session: AsyncSession, envelope: MessageEnvelope) -> None:
    """Transactional Inbox handler for bt3.trade.projections (executes inside Inbox PG TX)."""
    payload = envelope.payload
    if envelope.type == ROUTING_BOOK_UPSERTED:
        try:
            await upsert_book_projection(session, payload, allow_equal_version=False)
        except (KeyError, ValueError, TypeError) as err:
            raise PermanentMessageError(f"Invalid book.upserted.v1 payload: {err}") from err
        return
    if envelope.type == ROUTING_BOOK_DELETED:
        try:
            book_uid = UUID(str(payload.get("book_uid") or envelope.aggregate_id))
            ver = int(payload.get("source_version") or envelope.aggregate_version or 1)
        except (ValueError, TypeError) as err:
            raise PermanentMessageError(f"Invalid book.deleted.v1 payload: {err}") from err
        await mark_book_deleted_projection(session, book_uid, ver)
        return
    if envelope.type == ROUTING_USER_UPSERTED:
        try:
            await upsert_seller_projection(session, payload, allow_equal_version=False)
        except (KeyError, ValueError, TypeError) as err:
            raise PermanentMessageError(f"Invalid user.upserted.v1 payload: {err}") from err
        return
    raise PermanentMessageError(f"Unsupported projection event type: {envelope.type}")


async def fetch_book_snapshot(catalog_client: InternalHTTPClient, book_uid: UUID) -> dict[str, Any]:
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


async def fetch_seller_snapshot(auth_client: InternalHTTPClient, user_uid: UUID) -> dict[str, Any]:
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


async def check_and_establish_delete_barrier(
    session: AsyncSession,
    book_uid: UUID,
    catalog_version: int,
) -> bool:
    """V2 Contract Section 2 deletion barrier row-lock protocol.

    Returns True when barrier is established (zero ACTIVE or INACTIVE listings exist),
    False when any referencing listing exists (caller responds 409 BookHasListings).
    """
    table = BookCatalogProjection.__table__
    anchor = (
        insert(table)
        .values(
            book_uid=book_uid,
            title="<barrier-anchor>",
            author="<barrier-anchor>",
            publisher="<barrier-anchor>",
            published_date=date(1970, 1, 1),
            published_date_precision="day",
            language="und",
            source_version=0,
            deletion_barrier=False,
            deleted_at=None,
            updated_at=func.clock_timestamp(),
        )
        .on_conflict_do_nothing(index_elements=[table.c.book_uid])
    )
    await session.execute(anchor)

    # Exclusive row lock serializes strictly against ListingService.create_listing FOR KEY SHARE.
    proj = (
        await session.execute(
            select(BookCatalogProjection)
            .where(BookCatalogProjection.book_uid == book_uid)
            .with_for_update()
        )
    ).scalar_one()

    has_listing = (
        await session.execute(select(TradeListing.uid).where(TradeListing.book_uid == book_uid).limit(1))
    ).scalar_one_or_none()
    if has_listing is not None:
        await session.commit()
        return False

    proj.deletion_barrier = True
    if proj.deleted_at is None:
        proj.deleted_at = (await session.execute(select(func.clock_timestamp()))).scalar_one()
    proj.source_version = max(int(proj.source_version), int(catalog_version))
    proj.updated_at = (await session.execute(select(func.clock_timestamp()))).scalar_one()
    await session.commit()
    return True


async def _fetch_all_catalog_books(catalog_client: InternalHTTPClient, *, page_size: int = 200) -> list[dict[str, Any]]:
    items: list[dict[str, Any]] = []
    after_uid: str | None = None
    while True:
        params: dict[str, Any] = {"limit": page_size}
        if after_uid:
            params["after_uid"] = after_uid
        resp = await catalog_client.get(
            "/internal/v1/catalog/books",
            params=params,
            timeout=TimeoutProfile(connect=0.5, read=3.0, write=0.5, pool=0.5),
            retries=1,
        )
        if resp.status_code != 200:
            raise UpstreamUnavailable(f"Catalog snapshot listing failed ({resp.status_code})", "catalog_unavailable")
        data = resp.json()
        items.extend(data["items"])
        after_uid = data.get("next_after_uid")
        if not after_uid:
            break
    return items


async def _fetch_all_auth_users(auth_client: InternalHTTPClient, *, page_size: int = 200) -> list[dict[str, Any]]:
    items: list[dict[str, Any]] = []
    after_uid: str | None = None
    while True:
        params: dict[str, Any] = {"limit": page_size}
        if after_uid:
            params["after_uid"] = after_uid
        resp = await auth_client.get(
            "/internal/v1/auth/users",
            params=params,
            timeout=TimeoutProfile(connect=0.5, read=3.0, write=0.5, pool=0.5),
            retries=1,
        )
        if resp.status_code != 200:
            raise UpstreamUnavailable(f"Auth snapshot listing failed ({resp.status_code})", "auth_unavailable")
        data = resp.json()
        items.extend(data["items"])
        after_uid = data.get("next_after_uid")
        if not after_uid:
            break
    return items


def _book_fingerprint(row: dict[str, Any]) -> str:
    canonical = {
        "uid": str(row.get("uid") or row.get("book_uid")),
        "title": row["title"],
        "author": row["author"],
        "isbn": row.get("isbn"),
        "publisher": row["publisher"],
        "published_date": str(row["published_date"]),
        "published_date_precision": row.get("published_date_precision") or "day",
        "page_count": row.get("page_count"),
        "language": row["language"],
        "description": row.get("description"),
        "cover_url": row.get("cover_url"),
        "owner_uid": str(row.get("owner_uid") or row.get("user_uid")) if (row.get("owner_uid") or row.get("user_uid")) else None,
        "version": int(row.get("source_version") or row.get("catalog_version") or 1),
    }
    return hashlib.sha256(json.dumps(canonical, sort_keys=True, ensure_ascii=False).encode("utf-8")).hexdigest()


def _seller_fingerprint(row: dict[str, Any]) -> str:
    canonical = {
        "uid": str(row.get("uid") or row.get("user_uid")),
        "username": row["username"],
        "is_verified": bool(row["is_verified"]),
        "version": int(row.get("source_version") or row.get("profile_version") or 1),
    }
    return hashlib.sha256(json.dumps(canonical, sort_keys=True, ensure_ascii=False).encode("utf-8")).hexdigest()


async def rebuild_projections(
    sessions: async_sessionmaker[AsyncSession],
    *,
    catalog_client: InternalHTTPClient,
    auth_client: InternalHTTPClient,
    reconcile_deletes: bool = True,
    books_snapshot: list[dict[str, Any]] | None = None,
    users_snapshot: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Overlap-safe full/incremental projection rebuild from authoritative Catalog & Auth snapshots.

    - Uses allow_equal_version=True (excluded.source_version >= current.source_version AND NOT deletion_barrier)
      so corrupted same-version rows are repaired while newer live RabbitMQ events (v_live > v_snap) and active
      deletion barriers are NEVER overwritten or cleared.
    - When reconcile_deletes=True, checks only active projections last updated BEFORE rebuild_started_at and
      verifies 404 against Catalog before marking deletion_barrier=True, preventing false deletion of books
      created concurrently during the rebuild window.
    """
    async with sessions() as session:
        rebuild_started_at = (await session.execute(select(func.clock_timestamp()))).scalar_one()

    books = books_snapshot if books_snapshot is not None else await _fetch_all_catalog_books(catalog_client)
    users = users_snapshot if users_snapshot is not None else await _fetch_all_auth_users(auth_client)

    seen_books: set[UUID] = set()
    seen_users: set[UUID] = set()
    async with sessions.begin() as session:
        for book in books:
            seen_books.add(UUID(str(book.get("book_uid") or book["uid"])))
            await upsert_book_projection(session, book, allow_equal_version=True)
        for user in users:
            seen_users.add(UUID(str(user.get("user_uid") or user["uid"])))
            await upsert_seller_projection(session, user, allow_equal_version=True)

    barriers_added = 0
    orphan_sellers_removed = 0
    concurrent_refreshed = 0
    if reconcile_deletes:
        async with sessions() as session:
            candidates = (
                await session.execute(
                    select(BookCatalogProjection.book_uid, BookCatalogProjection.source_version).where(
                        BookCatalogProjection.deletion_barrier.is_(False),
                        BookCatalogProjection.updated_at < rebuild_started_at,
                    )
                )
            ).all()
            seller_candidates = (
                await session.execute(
                    select(SellerProjection.user_uid).where(SellerProjection.updated_at < rebuild_started_at)
                )
            ).scalars().all()
        for uid, current_ver in candidates:
            if uid in seen_books:
                continue
            try:
                live_book = await fetch_book_snapshot(catalog_client, uid)
            except BookNotFound:
                async with sessions.begin() as session:
                    await mark_book_deleted_projection(session, uid, max(1, int(current_ver)))
                barriers_added += 1
            else:
                async with sessions.begin() as session:
                    await upsert_book_projection(session, live_book, allow_equal_version=True)
                concurrent_refreshed += 1

        for uid in seller_candidates:
            if uid in seen_users:
                continue
            try:
                resp = await auth_client.get(
                    f"/internal/v1/auth/users/{uid}/status",
                    timeout=TimeoutProfile(connect=0.3, read=0.8, write=0.5, pool=0.5),
                    retries=1,
                )
            except InternalClientError:
                continue
            if resp.status_code == 404:
                async with sessions.begin() as session:
                    has_listing = (
                        await session.execute(select(TradeListing.uid).where(TradeListing.seller_uid == uid).limit(1))
                    ).scalar_one_or_none()
                    if has_listing is None:
                        await session.execute(delete(SellerProjection).where(SellerProjection.user_uid == uid))
                        orphan_sellers_removed += 1
            elif resp.status_code == 200:
                async with sessions.begin() as session:
                    await upsert_seller_projection(session, resp.json(), allow_equal_version=True)
                concurrent_refreshed += 1

    result = {
        "books_processed": len(books),
        "sellers_processed": len(users),
        "barriers_added": barriers_added,
        "orphan_sellers_removed": orphan_sellers_removed,
        "concurrent_refreshed": concurrent_refreshed,
    }
    emit("trade.projections.rebuilt", service="trade", **result)
    return result


async def reconcile_projections(
    sessions: async_sessionmaker[AsyncSession],
    *,
    catalog_client: InternalHTTPClient,
    auth_client: InternalHTTPClient,
) -> dict[str, Any]:
    """Compare authoritative Catalog & Auth snapshots against trade_db read projections."""
    auth_books = await _fetch_all_catalog_books(catalog_client)
    auth_users = await _fetch_all_auth_users(auth_client)

    expected_books = {UUID(str(b["uid"])): _book_fingerprint(b) for b in auth_books}
    expected_sellers = {UUID(str(u["uid"])): _seller_fingerprint(u) for u in auth_users}

    async with sessions() as session:
        proj_books = (
            await session.execute(
                select(BookCatalogProjection).where(BookCatalogProjection.deletion_barrier.is_(False))
            )
        ).scalars().all()
        proj_sellers = (await session.execute(select(SellerProjection))).scalars().all()

    actual_books = {
        b.book_uid: _book_fingerprint(
            {
                "book_uid": b.book_uid,
                "title": b.title,
                "author": b.author,
                "isbn": b.isbn,
                "publisher": b.publisher,
                "published_date": b.published_date.isoformat(),
                "published_date_precision": b.published_date_precision,
                "page_count": b.page_count,
                "language": b.language,
                "description": b.description,
                "cover_url": b.cover_url,
                "owner_uid": b.owner_uid,
                "source_version": b.source_version,
            }
        )
        for b in proj_books
    }
    actual_sellers = {
        s.user_uid: _seller_fingerprint(
            {
                "user_uid": s.user_uid,
                "username": s.username,
                "is_verified": s.is_verified,
                "source_version": s.source_version,
            }
        )
        for s in proj_sellers
    }

    missing_books = sorted(str(u) for u in (expected_books.keys() - actual_books.keys()))
    extra_books = sorted(str(u) for u in (actual_books.keys() - expected_books.keys()))
    mismatched_books = sorted(
        str(u) for u in (expected_books.keys() & actual_books.keys()) if expected_books[u] != actual_books[u]
    )

    missing_sellers = sorted(str(u) for u in (expected_sellers.keys() - actual_sellers.keys()))
    extra_sellers = sorted(str(u) for u in (actual_sellers.keys() - expected_sellers.keys()))
    mismatched_sellers = sorted(
        str(u) for u in (expected_sellers.keys() & actual_sellers.keys()) if expected_sellers[u] != actual_sellers[u]
    )

    ok = not (missing_books or extra_books or mismatched_books or missing_sellers or extra_sellers or mismatched_sellers)
    return {
        "ok": ok,
        "books": {
            "expected_count": len(expected_books),
            "actual_active_count": len(actual_books),
            "missing_count": len(missing_books),
            "extra_active_count": len(extra_books),
            "mismatched_count": len(mismatched_books),
            "missing_sample": missing_books[:10],
            "extra_sample": extra_books[:10],
            "mismatched_sample": mismatched_books[:10],
        },
        "sellers": {
            "expected_count": len(expected_sellers),
            "actual_count": len(actual_sellers),
            "missing_count": len(missing_sellers),
            "extra_count": len(extra_sellers),
            "mismatched_count": len(mismatched_sellers),
            "missing_sample": missing_sellers[:10],
            "extra_sample": extra_sellers[:10],
            "mismatched_sample": mismatched_sellers[:10],
        },
    }
