"""BT3 transition compatibility FastAPI application.

Serves un-migrated external routes during M1 Strangler Fig extraction while
using bt_common local Ed25519 JWT + Redis verification when BT3_AUTH_DELEGATED=true
and exposing stable internal contracts (/internal/v1/catalog/users/{uid}/contributions
in T2; /internal/v1/catalog-barriers/books/{uid}/delete-check in T3).
"""

from __future__ import annotations

from contextlib import asynccontextmanager
from dataclasses import dataclass
import os
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, FastAPI, Query, Request, status
from pydantic import BaseModel, Field
from redis.asyncio import Redis
from sqlalchemy import exists, func, or_, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import lazyload
from sqlmodel.ext.asyncio.session import AsyncSession

from bt_common.auth_verify import (
    AuthenticatedActor,
    PublicKeyRing,
    SecurityStateVerifier,
    make_bearer_dependency,
)
from bt_common.errors import BookHasListings, BookNotFound, ListingAlreadyActive, ListingNotFound, register_common_errors
from bt_common.health import create_health_router
from bt_common.http_client import InternalHTTPClient, TimeoutProfile
from bt_common.internal_auth import require_internal_service
from bt_common.telemetry import register_common_middleware
from src.analytics.routes import analytics_router
from src.auth.dependencies import get_current_user as legacy_get_current_user
from src.auth.routes import auth_router
from src.books.routes import book_router
from src.books.schemas import Book as BookSchema
from src.config import Config
from src.db.main import async_engine, get_session
from src.db.models import Book, Listing, ListingStatus, Review
from src.errors import register_all_errors
from src.favorites.routes import favorite_router
from src.flash_sales.routes import flash_router
from src.listings.routes import listing_router as legacy_listing_router, public_listing_query
from src.listings.schemas import (
    MAX_LISTING_PAGE,
    ListingCreateModel,
    ListingModel,
    ListingPage,
    ListingPriceModel,
    PublicListingModel,
    PublicListingPage,
    PublicListingQuery,
    StockAdjustmentModel,
    StockRestockModel,
)
from src.listings.service import ListingService
from src.observability.routes import router as metrics_router
from src.orders.routes import order_router
from src.reviews.routes import review_router
from src.reviews.schemas import ReviewModel
from src.tags.routes import tags_router

from .orders_bridge import ProjectionOrderService
from .projections import (
    BookCatalogProjection,
    SellerProjection,
    fetch_book_snapshot,
    fetch_seller_snapshot,
    upsert_book_projection,
    upsert_seller_projection,
)


class DeleteBarrierRequest(BaseModel):
    catalog_version: int = Field(default=1, ge=1)

version = "v1"
version_prefix = f"/api/{version}"


@dataclass(frozen=True)
class CompatActor:
    uid: UUID
    role: str
    is_verified: bool
    email: str | None = None


def _env_bool(name: str, default: bool = False) -> bool:
    raw = os.environ.get(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def _internal_secret() -> str:
    return os.environ.get("INTERNAL_SERVICE_SECRET", "")


async def _check_db() -> None:
    async with async_engine.connect() as conn:
        await conn.exec_driver_sql("SELECT 1")


async def _check_redis() -> bool:
    async with Redis.from_url(Config.REDIS_URL, socket_connect_timeout=0.3, socket_timeout=0.3) as client:
        return bool(await client.ping())


def _build_projection_listing_router(catalog_delegated: bool) -> APIRouter:
    """Listings router using seller_projection (M1-T2) and book_catalog_projection (M1-T3)."""
    from src.auth.dependencies import RoleChecker

    router = APIRouter()
    base_svc = ListingService()
    seller_roles = Depends(RoleChecker(["user", "admin"]))

    def _public_query():
        if catalog_delegated:
            return (
                select(Listing, BookCatalogProjection, SellerProjection.username)
                .join(BookCatalogProjection, BookCatalogProjection.book_uid == Listing.book_uid)
                .join(SellerProjection, SellerProjection.user_uid == Listing.seller_uid)
                .where(Listing.status == ListingStatus.ACTIVE)
            )
        return (
            select(Listing, Book, SellerProjection.username)
            .join(Book, Book.uid == Listing.book_uid)
            .join(SellerProjection, SellerProjection.user_uid == Listing.seller_uid)
            .options(lazyload(Book.reviews), lazyload(Book.tags))
            .where(Listing.status == ListingStatus.ACTIVE)
        )

    def _to_public_model(row) -> PublicListingModel:
        listing, book_obj, seller_username = row
        if isinstance(book_obj, BookCatalogProjection):
            book_model = BookSchema(
                uid=book_obj.book_uid,
                title=book_obj.title,
                author=book_obj.author,
                publisher=book_obj.publisher,
                published_date=book_obj.published_date,
                published_date_precision=book_obj.published_date_precision,
                page_count=book_obj.page_count,
                language=book_obj.language,
                isbn=book_obj.isbn,
                description=book_obj.description,
                cover_url=book_obj.cover_url,
                created_at=book_obj.created_at,
                update_at=book_obj.update_at,
            )
        else:
            book_model = BookSchema.model_validate(book_obj)
        return PublicListingModel(
            **ListingModel.model_validate(listing).model_dump(),
            book=book_model,
            seller_username=seller_username,
        )

    @router.get("/", response_model=PublicListingPage)
    async def browse_listings(
        session: AsyncSession = Depends(get_session),
        query: PublicListingQuery = Depends(public_listing_query),
    ):
        book_entity = BookCatalogProjection if catalog_delegated else Book
        stmt = _public_query()
        if query.book_uid is not None:
            stmt = stmt.where(Listing.book_uid == query.book_uid)
        if query.q is not None:
            stmt = stmt.where(
                or_(
                    book_entity.title.icontains(query.q, autoescape=True),
                    book_entity.author.icontains(query.q, autoescape=True),
                    book_entity.isbn.icontains(query.q, autoescape=True),
                )
            )
        if query.in_stock is not None:
            stmt = stmt.where(Listing.stock > 0 if query.in_stock else Listing.stock == 0)
        if query.max_price_cents is not None:
            stmt = stmt.where(Listing.price_cents <= query.max_price_cents)
        order = {
            "latest": Listing.created_at.desc(),
            "price_asc": Listing.price_cents.asc(),
            "price_desc": Listing.price_cents.desc(),
        }
        stmt = (
            stmt.order_by(order[query.sort], Listing.uid.desc())
            .offset((query.page - 1) * query.page_size)
            .limit(query.page_size + 1)
        )
        rows = (await session.execute(stmt)).all()
        return PublicListingPage(
            items=[_to_public_model(r) for r in rows[: query.page_size]],
            page=query.page,
            page_size=query.page_size,
            has_next=query.page < MAX_LISTING_PAGE and len(rows) > query.page_size,
        )

    @router.post("/", response_model=ListingModel, status_code=status.HTTP_201_CREATED, dependencies=[seller_roles])
    async def create_listing(
        data: ListingCreateModel,
        request: Request,
        session: AsyncSession = Depends(get_session),
        actor: CompatActor = Depends(legacy_get_current_user),
    ):
        # Pull missing projections BEFORE opening/holding write row locks.
        seller_snap = None
        if (await session.get(SellerProjection, actor.uid)) is None:
            seller_snap = await fetch_seller_snapshot(request.app.state.auth_client, actor.uid)

        book_snap = None
        if catalog_delegated:
            existing_proj = await session.get(BookCatalogProjection, data.book_uid)
            if existing_proj is None:
                book_snap = await fetch_book_snapshot(request.app.state.catalog_client, data.book_uid)
            elif existing_proj.deletion_barrier or existing_proj.deleted_at is not None:
                raise BookNotFound()

        # Close read snapshot transaction before starting locked write transaction.
        await session.rollback()

        if seller_snap is not None:
            await upsert_seller_projection(session, seller_snap)

        if catalog_delegated:
            if book_snap is not None:
                await upsert_book_projection(session, book_snap)
            # Serialize against concurrent Catalog deletion barrier on the projection row lock.
            proj_stmt = (
                select(BookCatalogProjection)
                .where(BookCatalogProjection.book_uid == data.book_uid)
                .with_for_update(read=True, key_share=True)
            )
            proj = (await session.execute(proj_stmt)).scalar_one_or_none()
            if proj is None or proj.deletion_barrier or proj.deleted_at is not None:
                await session.rollback()
                raise BookNotFound()
        else:
            book_stmt = select(Book.uid).where(Book.uid == data.book_uid).with_for_update(read=True, key_share=True)
            if (await session.execute(book_stmt)).scalar_one_or_none() is None:
                await session.rollback()
                raise BookNotFound()

        listing = Listing(**data.model_dump(), seller_uid=actor.uid)
        session.add(listing)
        try:
            await session.commit()
        except IntegrityError as error:
            await session.rollback()
            cause = getattr(getattr(error, "orig", None), "__cause__", None)
            if getattr(cause, "constraint_name", None) == "uq_listings_active_seller_book":
                raise ListingAlreadyActive() from error
            raise
        await session.refresh(listing)
        return listing

    @router.get("/me", response_model=ListingPage, dependencies=[seller_roles])
    async def get_my_listings(
        session: AsyncSession = Depends(get_session),
        actor: CompatActor = Depends(legacy_get_current_user),
        page: Annotated[int, Query(ge=1, le=MAX_LISTING_PAGE)] = 1,
        page_size: Annotated[int, Query(ge=1, le=100)] = 20,
    ) -> ListingPage:
        return await base_svc.get_seller_listings(actor.uid, page, page_size, session)

    @router.get("/{listing_uid}", response_model=PublicListingModel | ListingModel)
    async def get_listing(
        listing_uid: UUID,
        session: AsyncSession = Depends(get_session),
        include_context: bool = False,
    ):
        if include_context:
            row = (await session.execute(_public_query().where(Listing.uid == listing_uid))).one_or_none()
            if row is None:
                raise ListingNotFound()
            return _to_public_model(row)
        return await base_svc.get_active_listing(listing_uid, session)

    @router.patch("/{listing_uid}", response_model=ListingModel, dependencies=[seller_roles])
    async def update_listing_price(
        listing_uid: UUID,
        data: ListingPriceModel,
        session: AsyncSession = Depends(get_session),
        actor: CompatActor = Depends(legacy_get_current_user),
    ):
        return await base_svc.update_price(listing_uid, data, session, actor=actor)

    @router.post("/{listing_uid}/deactivate", response_model=ListingModel, dependencies=[seller_roles])
    async def deactivate_listing(
        listing_uid: UUID,
        session: AsyncSession = Depends(get_session),
        actor: CompatActor = Depends(legacy_get_current_user),
    ):
        return await base_svc.deactivate(listing_uid, session, actor=actor)

    @router.post("/{listing_uid}/stock/restock", response_model=ListingModel, dependencies=[seller_roles])
    async def restock_listing(
        listing_uid: UUID,
        data: StockRestockModel,
        session: AsyncSession = Depends(get_session),
        actor: CompatActor = Depends(legacy_get_current_user),
    ):
        return await base_svc.adjust_stock(listing_uid, data.quantity, session, actor=actor)

    @router.patch("/{listing_uid}/stock", response_model=ListingModel, dependencies=[seller_roles])
    async def adjust_listing_stock(
        listing_uid: UUID,
        data: StockAdjustmentModel,
        session: AsyncSession = Depends(get_session),
        actor: CompatActor = Depends(legacy_get_current_user),
    ):
        return await base_svc.adjust_stock(listing_uid, data.delta, session, actor=actor)

    return router


def create_app() -> FastAPI:
    auth_delegated = _env_bool("BT3_AUTH_DELEGATED", default=False)
    catalog_delegated = _env_bool("BT3_CATALOG_DELEGATED", default=False)
    auth_redis = Redis.from_url(Config.REDIS_URL, socket_connect_timeout=1.5, socket_timeout=1.5)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        auth_client = InternalHTTPClient(
            caller_service="compat",
            target_service="auth",
            base_url=os.environ.get("AUTH_INTERNAL_BASE_URL", "http://auth-api:8000"),
            internal_secret=_internal_secret,
            timeout=TimeoutProfile(connect=0.3, read=0.8, write=0.5, pool=0.5),
            max_connections=16,
            max_keepalive_connections=8,
        )
        catalog_client = InternalHTTPClient(
            caller_service="compat",
            target_service="catalog",
            base_url=os.environ.get("CATALOG_INTERNAL_BASE_URL", "http://catalog-api:8000"),
            internal_secret=_internal_secret,
            timeout=TimeoutProfile(connect=0.3, read=0.8, write=0.5, pool=0.5),
            max_connections=16,
            max_keepalive_connections=8,
        )
        app.state.auth_client = auth_client
        app.state.catalog_client = catalog_client
        try:
            yield
        finally:
            await auth_client.aclose()
            await catalog_client.aclose()
            await auth_redis.aclose()

    app = FastAPI(
        title="BookTrade BT3 Compat API",
        version=version,
        openapi_url=f"{version_prefix}/openapi.json",
        docs_url=f"{version_prefix}/docs",
        redoc_url=f"{version_prefix}/redoc",
        lifespan=lifespan,
    )
    register_common_errors(app)
    register_all_errors(app)
    register_common_middleware(
        app,
        service_name="compat",
        allowed_hosts=Config.API_TRUSTED_HOSTS,
        metrics_enabled=Config.METRICS_ENABLED,
    )

    if auth_delegated:
        key_ring = PublicKeyRing.from_sources(
            public_key_pem=os.environ.get("JWT_PUBLIC_KEY_PEM") or None,
            public_key_path=os.environ.get("JWT_PUBLIC_KEY_PATH", "/run/secrets/auth_ed25519_public.pem"),
            public_keys_json=os.environ.get("JWT_PUBLIC_KEYS_JSON") or None,
            default_kid=os.environ.get("JWT_KEY_ID", "bt3-auth-ed25519-v1"),
        )
        verifier = SecurityStateVerifier(lambda: auth_redis, lambda: Config.REDIS_KEY_PREFIX)
        bearer_dep = make_bearer_dependency(
            key_ring_provider=lambda: key_ring,
            state_verifier=verifier,
            expected_use="access",
            require_verified=True,
        )

        async def delegated_current_user(actor: AuthenticatedActor = Depends(bearer_dep)) -> CompatActor:
            return CompatActor(uid=actor.uid, role=actor.role, is_verified=actor.is_verified, email=actor.email)

        app.dependency_overrides[legacy_get_current_user] = delegated_current_user

    internal_router = APIRouter(prefix="/internal/v1", include_in_schema=False)

    @internal_router.get("/compat/ping")
    async def internal_ping(caller: str = require_internal_service(_internal_secret)):
        return {"status": "ok", "service": "compat", "caller": caller}

    @internal_router.post("/catalog-barriers/books/{book_uid}/delete-check")
    async def book_delete_barrier_check(
        book_uid: UUID,
        body: DeleteBarrierRequest,
        _caller: str = require_internal_service(_internal_secret, allowed_services={"catalog", "compat"}),
        session: AsyncSession = Depends(get_session),
    ):
        """V2 Contract Section 2 Phase 2: row-lock book_catalog_projection and establish deletion_barrier."""
        from datetime import date as date_cls

        table = BookCatalogProjection.__table__
        # 1. Guarantee anchor row exists so FOR UPDATE serializes even unprojected books.
        anchor = (
            pg_insert(table)
            .values(
                book_uid=book_uid,
                title="",
                author="",
                publisher="",
                published_date=date_cls(1970, 1, 1),
                published_date_precision="day",
                language="",
                source_version=0,
                deletion_barrier=False,
                updated_at=func.clock_timestamp(),
            )
            .on_conflict_do_nothing(index_elements=[table.c.book_uid])
        )
        await session.execute(anchor)

        # 2. Acquire exclusive row lock (serializes with create_listing FOR KEY SHARE).
        proj = (
            await session.execute(
                select(BookCatalogProjection)
                .where(BookCatalogProjection.book_uid == book_uid)
                .with_for_update()
            )
        ).scalar_one()

        # 3. Check ANY referencing listing (ACTIVE or INACTIVE, matching ON DELETE RESTRICT).
        has_listings = (
            await session.execute(select(exists().where(Listing.book_uid == book_uid)))
        ).scalar_one()
        if has_listings:
            await session.rollback()
            raise BookHasListings()

        # 4. Establish durable deletion_barrier atomically under the same row lock.
        proj.deletion_barrier = True
        if proj.deleted_at is None:
            proj.deleted_at = (await session.execute(select(func.clock_timestamp()))).scalar_one()
        proj.source_version = max(int(proj.source_version), int(body.catalog_version))
        proj.updated_at = (await session.execute(select(func.clock_timestamp()))).scalar_one()
        new_ver = int(proj.source_version)
        await session.commit()
        return {
            "status": "BarrierEstablished",
            "book_uid": str(book_uid),
            "source_version": new_ver,
            "deletion_barrier": True,
        }

    if not catalog_delegated:
        # Stable internal contract used by Auth /auth/me before Catalog splits out in M1-T3.
        @internal_router.get("/catalog/users/{user_uid}/contributions")
        async def user_contributions(
            user_uid: UUID,
            _caller: str = require_internal_service(_internal_secret, allowed_services={"auth", "compat"}),
            session: AsyncSession = Depends(get_session),
        ):
            books = (
                await session.execute(
                    select(Book)
                    .where(Book.user_uid == user_uid)
                    .options(lazyload(Book.reviews), lazyload(Book.tags))
                    .order_by(Book.created_at.desc().nulls_last(), Book.uid.desc())
                )
            ).scalars().all()
            reviews = (
                await session.execute(
                    select(Review)
                    .where(Review.user_uid == user_uid)
                    .order_by(Review.created_at.desc().nulls_last(), Review.uid.desc())
                )
            ).scalars().all()
            return {
                "books": [BookSchema.model_validate(b).model_dump(mode="json") for b in books],
                "reviews": [ReviewModel.model_validate(r, from_attributes=True).model_dump(mode="json") for r in reviews],
            }

    app.include_router(internal_router)

    if not auth_delegated:
        app.include_router(auth_router, prefix=f"{version_prefix}/auth", tags=["auth"])
    if not catalog_delegated:
        app.include_router(book_router, prefix=f"{version_prefix}/books", tags=["books"])
        app.include_router(review_router, prefix=f"{version_prefix}/reviews", tags=["reviews"])
        app.include_router(tags_router, prefix=f"{version_prefix}/tags", tags=["tags"])
        app.include_router(favorite_router, prefix=f"{version_prefix}/favorites", tags=["favorites"])
        app.include_router(analytics_router, prefix=f"{version_prefix}/analytics", tags=["analytics"])

    if auth_delegated or catalog_delegated:
        app.include_router(
            _build_projection_listing_router(catalog_delegated=catalog_delegated),
            prefix=f"{version_prefix}/listings",
            tags=["listings"],
        )
    else:
        app.include_router(legacy_listing_router, prefix=f"{version_prefix}/listings", tags=["listings"])

    if catalog_delegated:
        # Swap OrderService instance inside orders routes module for projection-backed book_title snapshot.
        from src.orders import routes as orders_routes_mod

        orders_routes_mod.order_service = ProjectionOrderService()

    app.include_router(order_router, prefix=f"{version_prefix}/orders", tags=["orders"])
    app.include_router(flash_router, prefix=f"{version_prefix}/flash-sales", tags=["flash sales"])
    app.include_router(create_health_router("compat", check_db=_check_db, check_critical_redis=_check_redis))
    app.include_router(metrics_router)
    return app


app = create_app()
