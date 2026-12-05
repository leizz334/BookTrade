"""Business service for Auth Service (authoritative writer of auth_db.users)."""

from __future__ import annotations

from datetime import datetime
from uuid import UUID

from fastapi.concurrency import run_in_threadpool
from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from bt_common.errors import (
    AccountDisabled,
    AccountNotVerified,
    InvalidToken,
    RevokedToken,
    UpstreamUnavailable,
    UserAlreadyExists,
    UserNotFound,
)
from bt_common.http_client import InternalClientError, InternalHTTPClient, TimeoutProfile

from .models import AuthUser
from .outbox import queue_security_sync, queue_user_upserted, queue_verification
from .schemas import UserBooksModel, UserContributionsResponse, UserCreateModel, UserSecurityUpdateModel
from .security import generate_passwd_hash, sync_user_security_state


class AuthService:
    async def get_user_by_email(self, email: str, session: AsyncSession) -> AuthUser | None:
        stmt = select(AuthUser).where(func.lower(func.btrim(AuthUser.email)) == email.strip().lower())
        return (await session.execute(stmt)).scalar_one_or_none()

    async def get_user_by_uid(
        self, uid: UUID, session: AsyncSession, *, for_update: bool = False
    ) -> AuthUser | None:
        return await session.get(AuthUser, uid, with_for_update=for_update, populate_existing=for_update)

    async def resolve_live_user(
        self, uid: UUID, cred_ver: int, session: AsyncSession, *, require_verified: bool = True
    ) -> AuthUser:
        user = await self.get_user_by_uid(uid, session)
        if user is None:
            raise InvalidToken()
        if not user.is_active:
            raise AccountDisabled()
        if user.security_version != cred_ver:
            raise RevokedToken()
        if require_verified and not user.is_verified:
            raise AccountNotVerified()
        return user

    async def create_user(self, user_data: UserCreateModel, session: AsyncSession) -> AuthUser:
        new_user = AuthUser(
            first_name=user_data.first_name,
            last_name=user_data.last_name,
            username=user_data.username,
            email=user_data.email,
            password_hash=await run_in_threadpool(generate_passwd_hash, user_data.password),
            role="user",
            is_verified=False,
            is_active=True,
            security_version=1,
            profile_version=1,
        )
        session.add(new_user)
        try:
            await session.flush()
            queue_verification(session, new_user.uid)
            queue_user_upserted(session, new_user)
            await session.commit()
        except IntegrityError as error:
            await session.rollback()
            constraint = getattr(getattr(error, "orig", None), "__cause__", None)
            constraint_name = getattr(constraint, "constraint_name", None) or getattr(
                getattr(error, "orig", None), "constraint_name", None
            )
            if constraint_name in {"uq_users_email_normalized", "uq_users_username_normalized"}:
                raise UserAlreadyExists() from error
            raise
        await session.refresh(new_user)
        return new_user

    async def resend_verification(self, user: AuthUser, session: AsyncSession) -> None:
        queue_verification(session, user.uid)
        await session.commit()

    async def mark_verified(self, user: AuthUser, session: AsyncSession) -> AuthUser:
        if not user.is_verified:
            user.is_verified = True
            user.profile_version += 1
            user.update_at = datetime.now()
            queue_user_upserted(session, user)
            await session.commit()
        return user

    async def reset_password(self, user: AuthUser, new_password: str, session: AsyncSession) -> AuthUser:
        user.password_hash = await run_in_threadpool(generate_passwd_hash, new_password)
        user.security_version += 1
        user.update_at = datetime.now()
        queue_security_sync(session, user.uid)
        await session.commit()
        await sync_user_security_state(
            user.uid,
            security_version=user.security_version,
            is_active=user.is_active,
        )
        return user

    async def update_security_state(
        self, target_uid: UUID, patch: UserSecurityUpdateModel, session: AsyncSession
    ) -> AuthUser:
        user = await self.get_user_by_uid(target_uid, session, for_update=True)
        if user is None:
            raise UserNotFound()
        security_changed = False
        profile_changed = False
        if patch.role is not None and patch.role != user.role:
            user.role = patch.role
            security_changed = True
            profile_changed = True
        if patch.is_active is not None and patch.is_active != user.is_active:
            user.is_active = patch.is_active
            security_changed = True
            profile_changed = True
        if patch.is_verified is not None and patch.is_verified != user.is_verified:
            user.is_verified = patch.is_verified
            profile_changed = True
            if not patch.is_verified:
                security_changed = True
        if security_changed:
            user.security_version += 1
            queue_security_sync(session, user.uid)
        if profile_changed:
            user.profile_version += 1
            user.update_at = datetime.now()
            queue_user_upserted(session, user)
        await session.commit()
        if security_changed:
            await sync_user_security_state(
                user.uid,
                security_version=user.security_version,
                is_active=user.is_active,
            )
        return user

    async def load_profile_with_contributions(
        self,
        user: AuthUser,
        catalog_client: InternalHTTPClient,
    ) -> UserBooksModel:
        # Stable internal contract: identical across M1-T2 (compat-api) and M1-T3+ (catalog-api).
        try:
            resp = await catalog_client.get(
                f"/internal/v1/catalog/users/{user.uid}/contributions",
                timeout=TimeoutProfile(connect=0.3, read=1.0, write=0.5, pool=0.5),
                retries=1,
            )
        except InternalClientError as exc:
            raise UpstreamUnavailable(
                "Catalog contributions temporarily unavailable",
                "catalog_unavailable",
            ) from exc
        if resp.status_code != 200:
            raise UpstreamUnavailable(
                "Catalog contributions temporarily unavailable",
                "catalog_unavailable",
            )
        contributions = UserContributionsResponse.model_validate(resp.json())
        return UserBooksModel(
            uid=user.uid,
            username=user.username,
            email=user.email,
            first_name=user.first_name,
            last_name=user.last_name,
            is_verified=user.is_verified,
            created_at=user.created_at,
            update_at=user.update_at,
            books=contributions.books,
            reviews=contributions.reviews,
        )
