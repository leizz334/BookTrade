"""Independent FastMail configuration for Auth Service."""

from html import escape

from fastapi_mail import ConnectionConfig, FastMail, MessageSchema, MessageType

from .config import get_settings

_mail: FastMail | None = None


def get_mail() -> FastMail:
    global _mail
    if _mail is None:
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


def create_message(recipients: list[str], subject: str, body: str) -> MessageSchema:
    return MessageSchema(recipients=recipients, subject=subject, body=body, subtype=MessageType.html)


def email_link(path: str, token: str) -> str:
    s = get_settings()
    base_url = s.PUBLIC_BASE_URL or f"http://{s.DOMAIN}"
    return escape(f"{base_url.rstrip('/')}/api/v1/auth/{path}/{token}", quote=True)
