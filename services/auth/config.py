"""Configuration for BookTrade BT3 Auth Service."""

from pydantic import BaseModel, Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class RateLimitRule(BaseModel):
    ip: int = Field(ge=1, le=100_000)
    account: int = Field(ge=1, le=100_000)
    window_seconds: int = Field(ge=1, le=86_400)


class AuthSettings(BaseSettings):
    SERVICE_NAME: str = "auth"
    DATABASE_URL: str
    REDIS_URL: str = "redis://redis-critical:6379/0"
    REDIS_KEY_PREFIX: str = "booktrade:bt3:"
    RABBITMQ_URL: str = ""

    # Asymmetric Ed25519 JWT configuration (private key resides ONLY in Auth).
    JWT_PRIVATE_KEY_PATH: str = "/run/secrets/auth_ed25519_private.pem"
    JWT_PRIVATE_KEY_PEM: str = ""
    JWT_PUBLIC_KEY_PATH: str = "/run/secrets/auth_ed25519_public.pem"
    JWT_PUBLIC_KEY_PEM: str = ""
    JWT_PUBLIC_KEYS_JSON: str = ""
    JWT_KEY_ID: str = "bt3-auth-ed25519-v1"
    JWT_ACCESS_TOKEN_TTL_SECONDS: int = Field(default=900, ge=60, le=3600)
    JWT_REFRESH_TOKEN_TTL_SECONDS: int = Field(default=2 * 24 * 3600, ge=300, le=30 * 24 * 3600)

    # Separate secret for email links, credential fingerprint, and rate-limit hashing.
    EMAIL_TOKEN_SECRET: str
    INTERNAL_SERVICE_SECRET: str
    CATALOG_INTERNAL_BASE_URL: str = "http://catalog-api:8000"

    AUTH_LOGIN_RATE_LIMIT: RateLimitRule = RateLimitRule(ip=30, account=8, window_seconds=60)
    AUTH_RESEND_RATE_LIMIT: RateLimitRule = RateLimitRule(ip=20, account=3, window_seconds=300)
    AUTH_RESET_RATE_LIMIT: RateLimitRule = RateLimitRule(ip=20, account=3, window_seconds=300)
    AUTH_SIGNUP_RATE_LIMIT: RateLimitRule = RateLimitRule(ip=20, account=3, window_seconds=300)
    AUTH_SEND_MAIL_RATE_LIMIT: RateLimitRule = RateLimitRule(ip=20, account=10, window_seconds=300)

    MAIL_USERNAME: str = "unused"
    MAIL_PASSWORD: str = "unused"
    MAIL_FROM: str = "noreply@example.org"
    MAIL_PORT: int = 1025
    MAIL_SERVER: str = "127.0.0.1"
    MAIL_FROM_NAME: str = "BookTrade"
    MAIL_STARTTLS: bool = False
    MAIL_SSL_TLS: bool = False
    USE_CREDENTIALS: bool = False
    VALIDATE_CERTS: bool = False
    DOMAIN: str = "localhost"
    PUBLIC_BASE_URL: str = ""

    DB_POOL_SIZE: int = Field(default=4, ge=1, le=20)
    DB_MAX_OVERFLOW: int = Field(default=4, ge=0, le=16)
    DB_POOL_TIMEOUT_SECONDS: float = Field(default=2.0, gt=0, le=30)

    METRICS_ENABLED: bool = False
    METRICS_PORT: int = Field(default=0, ge=0, le=65535)
    API_TRUSTED_HOSTS: list[str] = Field(
        default_factory=lambda: ["localhost", "127.0.0.1", "gateway", "auth-api", "catalog-api", "trade-api", "compat-api"]
    )

    model_config = SettingsConfigDict(extra="ignore")


_settings: AuthSettings | None = None


def get_settings() -> AuthSettings:
    global _settings
    if _settings is None:
        _settings = AuthSettings()
    return _settings


def reset_settings() -> None:
    global _settings
    _settings = None
