from pydantic import BaseModel, Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict



class RateLimitRule(BaseModel):
    ip: int = Field(ge=1, le=100_000)
    account: int = Field(ge=1, le=100_000)
    window_seconds: int = Field(ge=1, le=86_400)


class Settings(BaseSettings):
    METRICS_ENABLED: bool = False
    METRICS_PORT: int = Field(default=0, ge=0, le=65535)
    API_TRUSTED_HOSTS: list[str] = Field(default_factory=lambda: ["localhost", "127.0.0.1", "bookly-api-dc03.onrender.com"])
    DATABASE_URL: str
    JWT_SECRET: str
    JWT_ALGORITHM: str
    REDIS_URL: str = "redis://localhost:6379/0"
    CACHE_REDIS_URL: str | None = None
    REDIS_KEY_PREFIX: str = ""
    AUTH_LOGIN_RATE_LIMIT: RateLimitRule = RateLimitRule(ip=30, account=8, window_seconds=60)
    AUTH_RESEND_RATE_LIMIT: RateLimitRule = RateLimitRule(ip=20, account=3, window_seconds=300)
    AUTH_RESET_RATE_LIMIT: RateLimitRule = RateLimitRule(ip=20, account=3, window_seconds=300)
    AUTH_SIGNUP_RATE_LIMIT: RateLimitRule = RateLimitRule(ip=20, account=3, window_seconds=300)
    AUTH_SEND_MAIL_RATE_LIMIT: RateLimitRule = RateLimitRule(ip=20, account=10, window_seconds=300)
    MAIL_USERNAME: str
    MAIL_PASSWORD: str
    MAIL_FROM: str
    MAIL_PORT: int
    MAIL_SERVER: str
    MAIL_FROM_NAME: str
    MAIL_STARTTLS: bool = True
    MAIL_SSL_TLS: bool = False
    USE_CREDENTIALS: bool = True
    VALIDATE_CERTS: bool = True
    DOMAIN: str
    PUBLIC_BASE_URL: str = ""
    SIMULATED_PAYMENT_SECRET: SecretStr | None = None
    DB_POOL_SIZE: int = Field(default=5, ge=1, le=30)
    DB_MAX_OVERFLOW: int = Field(default=5, ge=0, le=20)
    DB_POOL_TIMEOUT_SECONDS: float = Field(default=2, gt=0, le=30)
    BOOK_DETAIL_ORIGIN_LIMIT: int = Field(default=4, ge=1, le=4)
    BOOK_DETAIL_ORIGIN_TIMEOUT_SECONDS: float = Field(default=0.75, gt=0, le=10)
    BOOK_UV_ENABLED: bool = False
    BOOK_UV_COOKIE_SECURE: bool = True
    FLASH_SALE_TEST_MODE: bool = False
    FLASH_SALE_DEMO_MODE: bool = False
    ORDER_EXPIRY_INTERVAL_SECONDS: int = Field(default=30, ge=1, le=3600)
    ORDER_EXPIRY_BATCH_SIZE: int = Field(default=100, ge=1, le=500)
    @property
    def cache_redis_url(self) -> str:
        return self.CACHE_REDIS_URL or self.REDIS_URL

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")


Config = Settings()


broker_url = Config.REDIS_URL
result_backend = Config.REDIS_URL
broker_transport_options = {"global_keyprefix": Config.REDIS_KEY_PREFIX}
result_backend_transport_options = {"global_keyprefix": Config.REDIS_KEY_PREFIX}
broker_connection_retry_on_startup = True
