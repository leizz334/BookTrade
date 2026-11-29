"""Queue verification intent, then resolve the account and mint a fresh link at delivery."""

from html import escape
from uuid import UUID

from sqlmodel import select
from sqlmodel.ext.asyncio.session import AsyncSession

from src.config import Config
from src.db.models import User
from src.mail import create_message, mail
from src.outbox.service import Sessions, enqueue

from .utils import create_email_token

VERIFY_EMAIL = "auth.email.verify"


def email_link(path: str, token: str) -> str:
    base_url = Config.PUBLIC_BASE_URL or f"http://{Config.DOMAIN}"
    return escape(f"{base_url.rstrip('/')}/api/v1/auth/{path}/{token}", quote=True)


def queue_verification(session: AsyncSession, user_uid: UUID) -> None:
    enqueue(session, VERIFY_EMAIL, {"user_uid": str(user_uid)})


async def deliver_verification(sessions: Sessions, payload: dict) -> None:
    uid = UUID(payload["user_uid"])
    async with sessions() as session:
        query = select(User.email).where(User.uid == uid, User.is_verified.is_(False))
        email = (await session.exec(query)).one_or_none()
    if email is None:
        return
    link = email_link("verify", create_email_token(uid, "verify"))
    await mail.send_message(create_message([email.strip()], "Verify your email", f'<a href="{link}">Verify email</a>'))
