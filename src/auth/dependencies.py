from collections.abc import Sequence
from hmac import compare_digest
from uuid import UUID

from fastapi import Depends, Request
from fastapi.security import HTTPBearer
from sqlmodel.ext.asyncio.session import AsyncSession

from src.db.main import get_session
from src.db.models import User
from src.db.redis import token_is_revoked
from src.errors import (
    AccessTokenRequired,
    AccountNotVerified,
    InsufficientPermission,
    InvalidToken,
    RefreshTokenRequired,
)

from .service import UserService
from .utils import TokenClaims, credential_fingerprint, decode_token

user_service = UserService()


class TokenBearer(HTTPBearer):
    token_use: str
    wrong_token_error: type[Exception]

    def __init__(self):
        super().__init__(auto_error=False)

    async def __call__(self, request: Request) -> TokenClaims:
        credentials = await super().__call__(request)
        if credentials is None:
            raise InvalidToken()
        token = decode_token(credentials.credentials)
        if token.token_use != self.token_use:
            raise self.wrong_token_error()
        if await token_is_revoked(token.sid, token.jti):
            raise InvalidToken()
        return token


class AccessTokenBearer(TokenBearer):
    token_use = "access"
    wrong_token_error = AccessTokenRequired


class RefreshTokenBearer(TokenBearer):
    token_use = "refresh"
    wrong_token_error = RefreshTokenRequired


async def resolve_token_user(token: TokenClaims, session: AsyncSession) -> User:
    user = await user_service.get_user_by_uid(token.sub, session)
    if user is None or not compare_digest(token.credential, credential_fingerprint(user.password_hash)):
        raise InvalidToken()
    if not user.is_verified:
        raise AccountNotVerified()
    return user


async def get_current_user(
    token: TokenClaims = Depends(AccessTokenBearer()),
    session: AsyncSession = Depends(get_session),
) -> User:
    return await resolve_token_user(token, session)


class RoleChecker:
    def __init__(self, allowed_roles: Sequence[str]):
        self.allowed_roles = allowed_roles

    def __call__(self, current_user: User = Depends(get_current_user)) -> bool:
        if current_user.role not in self.allowed_roles:
            raise InsufficientPermission()
        return True



def require_owner_or_admin(actor: User, owner_uid: UUID | None) -> None:
    if actor.role == "admin" or (actor.role == "user" and owner_uid is not None and actor.uid == owner_uid):
        return
    raise InsufficientPermission()
