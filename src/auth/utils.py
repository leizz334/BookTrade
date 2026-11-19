import logging
import uuid
from datetime import datetime, timedelta
from typing import Literal

from itsdangerous import BadData, URLSafeTimedSerializer

import jwt
from passlib.context import CryptContext

from src.config import Config
from src.errors import InvalidEmailToken

passwd_context = CryptContext(schemes=["bcrypt"])


ACCESS_TOKEN_EXPIRY = 3600


def generate_passwd_hash(password: str) -> str:
    hash = passwd_context.hash(password)

    return hash


def verify_password(password: str, hash: str) -> bool:
    return passwd_context.verify(password, hash)


def create_access_token(
    user_data: dict, expiry: timedelta = None, refresh: bool = False
):
    payload = {}

    payload["user"] = user_data
    payload["exp"] = datetime.now() + (
        expiry if expiry is not None else timedelta(seconds=ACCESS_TOKEN_EXPIRY)
    )
    payload["jti"] = str(uuid.uuid4())

    payload["refresh"] = refresh

    token = jwt.encode(
        payload=payload, key=Config.JWT_SECRET, algorithm=Config.JWT_ALGORITHM
    )

    return token


def decode_token(token: str) -> dict:
    try:
        token_data = jwt.decode(
            jwt=token, key=Config.JWT_SECRET, algorithms=[Config.JWT_ALGORITHM]
        )

        return token_data

    except jwt.PyJWTError as e:
        logging.exception(e)
        return None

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
