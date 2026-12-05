"""Configuration for BookTrade BT3 Trade Service."""

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class TradeSettings(BaseSettings):
    SERVICE_NAME: str = "trade"
    DATABASE_URL: str
    REDIS_URL: str = "redis://redis-critical:6379/0"
    REDIS_KEY_PREFIX: str = "booktrade:bt3:"
    RABBITMQ_URL: str = ""

    # Read-only asymmetric JWT public key (Trade NEVER holds Auth's signing private key).
    JWT_PUBLIC_KEY_PATH: str = "/run/secrets/auth_ed25519_public.pem"
    JWT_PUBLIC_KEY_PEM: str = ""
    JWT_PUBLIC_KEYS_JSON: str = ""
    JWT_KEY_ID: str = "bt3-auth-ed25519-v1"

    INTERNAL_SERVICE_SECRET: str
    SIMULATED_PAYMENT_SECRET: str = ""
    AUTH_INTERNAL_BASE_URL: str = "http://auth-api:8000"
    CATALOG_INTERNAL_BASE_URL: str = "http://catalog-api:8000"

    # Flash sale admission remains fail-closed by default (identical to monolith contract).
    FLASH_SALE_TEST_MODE: bool = False
    FLASH_SALE_DEMO_MODE: bool = False

    WORKER_POLL_INTERVAL_SECONDS: float = Field(default=0.5, gt=0.05, le=60.0)
    ORDER_EXPIRY_INTERVAL_SECONDS: float = Field(default=15.0, ge=0.5, le=300.0)

    DB_POOL_SIZE: int = Field(default=4, ge=1, le=20)
    DB_MAX_OVERFLOW: int = Field(default=4, ge=0, le=16)
    DB_POOL_TIMEOUT_SECONDS: float = Field(default=2.0, gt=0, le=30)

    METRICS_ENABLED: bool = False
    METRICS_PORT: int = Field(default=0, ge=0, le=65535)
    API_TRUSTED_HOSTS: list[str] = Field(
        default_factory=lambda: ["localhost", "127.0.0.1", "gateway", "auth-api", "catalog-api", "trade-api"]
    )

    model_config = SettingsConfigDict(extra="ignore")


_settings: TradeSettings | None = None


def get_settings() -> TradeSettings:
    global _settings
    if _settings is None:
        _settings = TradeSettings()
    return _settings


def reset_settings() -> None:
    global _settings
    _settings = None
