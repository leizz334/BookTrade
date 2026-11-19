from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict



class Settings(BaseSettings):
    DATABASE_URL: str
    JWT_SECRET: str
    JWT_ALGORITHM: str
    REDIS_URL: str = "redis://localhost:6379/0"
    REDIS_KEY_PREFIX: str = ""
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
    ORDER_EXPIRY_INTERVAL_SECONDS: int = Field(default=30, ge=1, le=3600)
    ORDER_EXPIRY_BATCH_SIZE: int = Field(default=100, ge=1, le=500)
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")


Config = Settings()


broker_url = Config.REDIS_URL
result_backend = Config.REDIS_URL
broker_transport_options = {"global_keyprefix": Config.REDIS_KEY_PREFIX}
result_backend_transport_options = {"global_keyprefix": Config.REDIS_KEY_PREFIX}
broker_connection_retry_on_startup = True
