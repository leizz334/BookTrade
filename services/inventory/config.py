"""Inventory Service isolated configuration (owns inventory_db; never holds Auth private key)."""

from functools import lru_cache

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class InventorySettings(BaseSettings):
    DATABASE_URL: str = "postgresql+asyncpg://bt3_inventory:dev@postgres:5432/inventory_db"
    REDIS_URL: str = "redis://redis-critical:6379/0"
    REDIS_KEY_PREFIX: str = "booktrade:bt3:"
    RABBITMQ_URL: str = ""

    JWT_PUBLIC_KEY_PEM: str = ""
    JWT_PUBLIC_KEY_PATH: str = "/run/secrets/auth_ed25519_public.pem"
    JWT_PUBLIC_KEYS_JSON: str = ""
    JWT_KEY_ID: str = "bt3-auth-ed25519-v1"
    INTERNAL_SERVICE_SECRET: str = ""

    AUTH_INTERNAL_BASE_URL: str = "http://auth-api:8000"
    CATALOG_INTERNAL_BASE_URL: str = "http://catalog-api:8000"
    ORDER_INTERNAL_BASE_URL: str = "http://order-api:8000"

    # Fail-closed flash admission gate: defaults to False; opt-in only for isolated BT3 test/demo environments.
    FLASH_SALE_TEST_MODE: bool = False
    FLASH_SALE_DEMO_MODE: bool = False
    FLASH_STREAM_MIN_IDLE_MS: int = 10_000

    STALE_RESERVATION_THRESHOLD_SECONDS: int = 1200
    WORKER_POLL_INTERVAL_SECONDS: float = 0.5

    DB_POOL_SIZE: int = 4
    DB_MAX_OVERFLOW: int = 4
    DB_POOL_TIMEOUT_SECONDS: float = 2.0
    METRICS_ENABLED: bool = True
    METRICS_PORT: int = 9105
    API_TRUSTED_HOSTS: list[str] = Field(
        default_factory=lambda: ["localhost", "127.0.0.1", "gateway", "auth-api", "catalog-api", "inventory-api", "order-api"]
    )

    model_config = SettingsConfigDict(env_file=None, extra="ignore")


@lru_cache
def get_settings() -> InventorySettings:
    return InventorySettings()
