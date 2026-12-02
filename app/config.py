"""Конфигурация приложения (pydantic-settings, переменные окружения)."""
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    api_key: str = "test-api-key"

    database_url: str = "postgresql+asyncpg://payment:payment@localhost:5432/payments"

    rabbitmq_url: str = "amqp://guest:guest@localhost:5672/"

    exchange_name: str = "payments"
    routing_key: str = "payments.new"
    queue_name: str = "payments.process"
    dlx_name: str = "payments.dlx"
    dlq_name: str = "payments.dlq"

    max_attempts: int = 3
    retry_base_delay: float = 1.0

    outbox_poll_interval: float = 0.5
    outbox_batch_size: int = 50

    emulate_delay_min: float = 2.0
    emulate_delay_max: float = 5.0
    emulate_success_rate: float = 0.9

    webhook_timeout: float = 5.0


settings = Settings()
