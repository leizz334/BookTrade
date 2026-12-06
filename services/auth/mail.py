"""Independent FastMail configuration for Auth Service (lazy-loaded to avoid worker RSS bloat)."""

from __future__ import annotations

from email.message import EmailMessage
from email.utils import formataddr
from html import escape
import ssl
from typing import Any

from .config import get_settings

_mail: Any | None = None


async def send_html_email(recipients: list[str], subject: str, body: str) -> None:
    """Lightweight SMTP sender avoiding FastAPI/Starlette/Jinja2 imports in auth-worker."""
    import aiosmtplib

    s = get_settings()
    msg = EmailMessage()
    msg["From"] = formataddr((s.MAIL_FROM_NAME, s.MAIL_FROM)) if s.MAIL_FROM_NAME else s.MAIL_FROM
    msg["To"] = ", ".join(r.strip() for r in recipients if r.strip())
    msg["Subject"] = subject
    msg.set_content(body, subtype="html")

    tls_context = None
    if s.MAIL_STARTTLS or s.MAIL_SSL_TLS:
        tls_context = ssl.create_default_context()
        if not s.VALIDATE_CERTS:
            tls_context.check_hostname = False
            tls_context.verify_mode = ssl.CERT_NONE

    kwargs: dict[str, Any] = {
        "hostname": s.MAIL_SERVER,
        "port": s.MAIL_PORT,
        "start_tls": s.MAIL_STARTTLS,
        "use_tls": s.MAIL_SSL_TLS,
        "tls_context": tls_context,
        "timeout": 15.0,
    }
    if s.USE_CREDENTIALS:
        kwargs["username"] = s.MAIL_USERNAME
        kwargs["password"] = s.MAIL_PASSWORD
    await aiosmtplib.send(msg, **kwargs)


def get_mail():
    global _mail
    if _mail is None:
        from fastapi_mail import ConnectionConfig, FastMail

        s = get_settings()
        cfg = ConnectionConfig(
            MAIL_USERNAME=s.MAIL_USERNAME,
            MAIL_PASSWORD=s.MAIL_PASSWORD,
            MAIL_FROM=s.MAIL_FROM,
            MAIL_PORT=s.MAIL_PORT,
            MAIL_SERVER=s.MAIL_SERVER,
            MAIL_FROM_NAME=s.MAIL_FROM_NAME,
            MAIL_STARTTLS=s.MAIL_STARTTLS,
            MAIL_SSL_TLS=s.MAIL_SSL_TLS,
            USE_CREDENTIALS=s.USE_CREDENTIALS,
            VALIDATE_CERTS=s.VALIDATE_CERTS,
        )
        _mail = FastMail(config=cfg)
    return _mail


def create_message(recipients: list[str], subject: str, body: str):
    from fastapi_mail import MessageSchema, MessageType

    return MessageSchema(recipients=recipients, subject=subject, body=body, subtype=MessageType.html)


def email_link(path: str, token: str) -> str:
    s = get_settings()
    base_url = s.PUBLIC_BASE_URL or f"http://{s.DOMAIN}"
    return escape(f"{base_url.rstrip('/')}/api/v1/auth/{path}/{token}", quote=True)
