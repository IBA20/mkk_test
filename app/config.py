from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file='.env',
        env_prefix='PAYMENTS_',
        extra='ignore',
    )

    database_url: str = 'postgresql+asyncpg://payments:payments@localhost:5432/payments'
    rabbitmq_url: str = 'amqp://guest:guest@localhost:5672/'
    api_key: str

    outbox_poll_interval: float = 0.5
    outbox_batch_size: int = 100

    max_attempts: int = 3
    retry_base_delay: float = 2.0  # задержки: base, base*2, ...

    gateway_min_delay: float = 2.0
    gateway_max_delay: float = 5.0
    gateway_success_rate: float = 0.9
    webhook_timeout: float = 5.0


settings = Settings()
