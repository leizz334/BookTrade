"""Configuration for BookTrade BT3 Catalog Service."""

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class CatalogSettings(BaseSettings):
    SERVICE_NAME: str = "catalog"
    DATABASE_URL: str
    REDIS_URL: str = "redis://redis-critical:6379/0"
    CACHE_REDIS_URL: str = "redis://redis-cache:6379/0"
    REDIS_KEY_PREFIX: str = "booktrade:bt3:"
    RABBITMQ_URL: str = ""

    # Read-only asymmetric JWT public key (Catalog NEVER holds Auth's signing private key).
    JWT_PUBLIC_KEY_PATH: str = "/run/secrets/auth_ed25519_public.pem"
    JWT_PUBLIC_KEY_PEM: str = ""
    JWT_PUBLIC_KEYS_JSON: str = ""
    JWT_KEY_ID: str = "bt3-auth-ed25519-v1"

    # Dedicated telemetry secret for rankings and daily UV (strictly separate from Auth secrets).
    CATALOG_TELEMETRY_SECRET: str
    INTERNAL_SERVICE_SECRET: str
    AUTH_INTERNAL_BASE_URL: str = "http://auth-api:8000"
    TRADE_INTERNAL_BASE_URL: str = "http://inventory-api:8000"

    BOOK_DETAIL_ORIGIN_LIMIT: int = Field(default=4, ge=1, le=4)
    BOOK_DETAIL_ORIGIN_TIMEOUT_SECONDS: float = Field(default=0.75, gt=0, le=10)
    BOOK_UV_ENABLED: bool = False
    BOOK_UV_COOKIE_SECURE: bool = True

    DELETING_RECOVERY_GRACE_SECONDS: int = Field(default=10, ge=0, le=3600)
    WORKER_POLL_INTERVAL_SECONDS: float = Field(default=1.0, gt=0.05, le=60.0)

    DB_POOL_SIZE: int = Field(default=4, ge=1, le=20)
    DB_MAX_OVERFLOW: int = Field(default=4, ge=0, le=16)
    DB_POOL_TIMEOUT_SECONDS: float = Field(default=2.0, gt=0, le=30)

    METRICS_ENABLED: bool = False
    METRICS_PORT: int = Field(default=0, ge=0, le=65535)
    API_TRUSTED_HOSTS: list[str] = Field(
        default_factory=lambda: ["localhost", "127.0.0.1", "gateway", "auth-api", "catalog-api", "trade-api", "compat-api"]
    )

    model_config = SettingsConfigDict(extra="ignore")


_settings: CatalogSettings | None = None


def get_settings() -> CatalogSettings:
    global _settings
    if _settings is None:
        _settings = CatalogSettings()
    return _settings


def reset_settings() -> None:
    global _settings
    _settings = None
