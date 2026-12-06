"""Order Service isolated configuration (owns order_db; never holds Auth private key)."""

from functools import lru_cache

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class OrderSettings(BaseSettings):
    DATABASE_URL: str = "postgresql+asyncpg://bt3_order:dev@postgres:5432/order_db"
    REDIS_URL: str = "redis://redis-critical:6379/0"
    REDIS_KEY_PREFIX: str = "booktrade:bt3:"
    RABBITMQ_URL: str = ""

    JWT_PUBLIC_KEY_PEM: str = ""
    JWT_PUBLIC_KEY_PATH: str = "/run/secrets/auth_ed25519_public.pem"
    JWT_PUBLIC_KEYS_JSON: str = ""
    JWT_KEY_ID: str = "bt3-auth-ed25519-v1"
    INTERNAL_SERVICE_SECRET: str = ""
    SIMULATED_PAYMENT_SECRET: str = ""

    INVENTORY_INTERNAL_BASE_URL: str = "http://inventory-api:8000"

    # M3-M4 Flash Sale compatibility gate: simulate-payment on flash orders stays closed in M3.
    FLASH_SALE_TEST_MODE: bool = False
    FLASH_SALE_DEMO_MODE: bool = False

    # Safety switch: new Order write endpoints can be gated during T1 data split before T2-T4 activation.
    ORDER_WRITES_ENABLED: bool = True

    RESERVATION_RPC_CONNECT_TIMEOUT: float = 0.3
    RESERVATION_RPC_READ_TIMEOUT: float = 1.8
    SAGA_RECOVERY_LEASE_SECONDS: int = 15
    SAGA_RECOVERY_MAX_ATTEMPTS: int = 8
    SAGA_RETRY_RESERVE_MAX_ATTEMPTS: int = 2
    ORDER_EXPIRY_INTERVAL_SECONDS: float = 5.0
    WORKER_POLL_INTERVAL_SECONDS: float = 0.5

    DB_POOL_SIZE: int = 4
    DB_MAX_OVERFLOW: int = 4
    DB_POOL_TIMEOUT_SECONDS: float = 2.0
    METRICS_ENABLED: bool = True
    METRICS_PORT: int = 9106
    API_TRUSTED_HOSTS: list[str] = Field(
        default_factory=lambda: ["localhost", "127.0.0.1", "gateway", "auth-api", "catalog-api", "inventory-api", "order-api"]
    )

    model_config = SettingsConfigDict(env_file=None, extra="ignore")


@lru_cache
def get_settings() -> OrderSettings:
    return OrderSettings()
