from datetime import datetime, timezone
from hmac import digest
from typing import Literal
import uuid

import jwt
from itsdangerous import BadData, URLSafeTimedSerializer
from passlib.context import CryptContext
from pydantic import BaseModel, StrictInt, ValidationError

from src.config import Config
from src.db.models import User
from src.errors import InvalidEmailToken, InvalidToken

passwd_context = CryptContext(schemes=["bcrypt"])
ACCESS_TOKEN_EXPIRY = 3600
REFRESH_TOKEN_EXPIRY = 2 * 24 * 3600


class TokenClaims(BaseModel):
    sub: uuid.UUID
    jti: uuid.UUID
    sid: uuid.UUID
    token_use: Literal["access", "refresh"]
    iat: StrictInt
    exp: StrictInt
    session_exp: StrictInt
    credential: str


def generate_passwd_hash(password: str) -> str:
    return passwd_context.hash(password)


def verify_password(password: str, password_hash: str) -> bool:
    try:
        return passwd_context.verify(password, password_hash)
    except (TypeError, ValueError):
        return False


def credential_fingerprint(password_hash: str) -> str:
    payload = ("booktrade.credential:" + password_hash).encode()
    return digest(Config.JWT_SECRET.encode(), payload, "sha256").hex()


def issue_session_tokens(user: User, previous: TokenClaims | None = None) -> dict[str, str]:
    now = int(datetime.now(timezone.utc).timestamp())
    session_id = previous.sid if previous is not None else uuid.uuid4()
    session_exp = previous.session_exp if previous is not None else now + REFRESH_TOKEN_EXPIRY
    if session_exp <= now:
        raise InvalidToken()

    credential = credential_fingerprint(user.password_hash)
    identity = {"email": user.email, "user_uid": str(user.uid), "role": user.role}
    tokens = {}
    for use in ("access", "refresh"):
        claims = {
            "sub": str(user.uid),
            "sid": str(session_id),
            "jti": str(uuid.uuid4()),
            "token_use": use,
            "iat": now,
            "exp": min(now + ACCESS_TOKEN_EXPIRY, session_exp) if use == "access" else session_exp,
            "session_exp": session_exp,
            "credential": credential,
            "user": identity,
            "refresh": use == "refresh",
        }
        tokens[f"{use}_token"] = jwt.encode(claims, Config.JWT_SECRET, algorithm=Config.JWT_ALGORITHM)
    return tokens


def decode_token(token: str) -> TokenClaims:
    try:
        payload = jwt.decode(token, Config.JWT_SECRET, algorithms=[Config.JWT_ALGORITHM])
        claims = TokenClaims.model_validate(payload)
    except (jwt.PyJWTError, ValidationError):
        raise InvalidToken() from None
    if not claims.iat < claims.exp <= claims.session_exp:
        raise InvalidToken()
    if claims.token_use == "refresh" and claims.exp != claims.session_exp:
        raise InvalidToken()
    return claims


EmailTokenPurpose = Literal["verify", "reset"]
EMAIL_TOKEN_TTL = {"verify": 24 * 60 * 60, "reset": 30 * 60}


def email_token_serializer(purpose: EmailTokenPurpose) -> URLSafeTimedSerializer:
    return URLSafeTimedSerializer(Config.JWT_SECRET, salt=f"booktrade.email.{purpose}")


def create_email_token(user_uid: uuid.UUID, purpose: EmailTokenPurpose) -> str:
    return email_token_serializer(purpose).dumps(str(user_uid))


def decode_email_token(token: str, purpose: EmailTokenPurpose) -> uuid.UUID:
    try:
        payload = email_token_serializer(purpose).loads(token, max_age=EMAIL_TOKEN_TTL[purpose])
        return uuid.UUID(payload)
    except (BadData, ValueError, TypeError, AttributeError):
        raise InvalidEmailToken() from None



class PasswordResetClaims(BaseModel):
    uid: uuid.UUID
    credential: str


def create_password_reset_token(user: User) -> str:
    claims = PasswordResetClaims(uid=user.uid, credential=credential_fingerprint(user.password_hash))
    return email_token_serializer("reset").dumps(claims.model_dump(mode="json"))


def decode_password_reset_token(token: str) -> PasswordResetClaims:
    try:
        payload = email_token_serializer("reset").loads(token, max_age=EMAIL_TOKEN_TTL["reset"])
        return PasswordResetClaims.model_validate(payload)
    except (BadData, ValidationError):
        raise InvalidEmailToken() from None
