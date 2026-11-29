from uuid import UUID

from fastapi.concurrency import run_in_threadpool
from sqlalchemy import func
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import raiseload, selectinload
from sqlmodel import select
from sqlmodel.ext.asyncio.session import AsyncSession

from src.db.models import Book, User
from src.errors import InvalidToken, UserAlreadyExists

from .notifications import queue_verification
from .schemas import UserCreateModel
from .utils import generate_passwd_hash


IDENTITY_ONLY = (raiseload(User.books), raiseload(User.reviews))


class UserService:
    async def get_user_by_email(self, email: str, session: AsyncSession) -> User | None:
        statement = select(User).options(*IDENTITY_ONLY).where(func.lower(func.btrim(User.email)) == email.strip().lower())
        return (await session.exec(statement)).first()

    async def get_user_by_uid(
        self, uid: UUID, session: AsyncSession, *, for_update: bool = False
    ) -> User | None:
        return await session.get(User, uid, with_for_update=for_update, options=IDENTITY_ONLY)

    async def load_profile(self, uid: UUID, session: AsyncSession) -> User:
        # Only /me includes relationships; books use the basic summary schema.
        statement = select(User).where(User.uid == uid).options(
            selectinload(User.books).options(raiseload(Book.reviews), raiseload(Book.tags)),
            selectinload(User.reviews),
        ).execution_options(populate_existing=True)
        user = (await session.exec(statement)).one_or_none()
        if user is None:
            raise InvalidToken()
        return user

    async def create_user(self, user_data: UserCreateModel, session: AsyncSession) -> User:
        new_user = User(
            **user_data.model_dump(exclude={"password"}),
            password_hash=await run_in_threadpool(generate_passwd_hash, user_data.password),
            role="user",
        )
        session.add(new_user)
        try:
            await session.flush()
            queue_verification(session, new_user.uid)
            await session.commit()
        except IntegrityError as error:
            await session.rollback()
            constraint = getattr(error.orig.__cause__, "constraint_name", None)
            if constraint in {"uq_users_email_normalized", "uq_users_username_normalized"}:
                raise UserAlreadyExists() from error
            raise
        return new_user

    async def resend_verification(self, user: User, session: AsyncSession) -> None:
        queue_verification(session, user.uid)
        await session.commit()

    async def update_user(self, user: User, user_data: dict, session: AsyncSession) -> User:
        for key, value in user_data.items():
            setattr(user, key, value)
        await session.commit()
        return user
