from pydantic import SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=('.env', '.env.local'), env_prefix='PAYMENTS_', extra='ignore')

    database_url: str
    rabbitmq_url: str
    api_key: SecretStr

    db_pool_size: int = 10
    db_max_overflow: int = 10

    outbox_poll_interval: float = 0.5
    outbox_batch_size: int = 100
    outbox_lease: float = 60.0  # на сколько relay захватывает событие
    delivery_limit: int = 5  # повторных доставок до DLQ (падения consumer)

    max_attempts: int = 3
    retry_base_delay: float = 2.0  # задержки: base, base*2, ...

    webhook_timeout: float = 5.0


class MockGatewaySettings(BaseSettings):
    """Параметры ЭМУЛЯТОРА шлюза. К настоящему шлюзу отношения не имеют."""

    model_config = SettingsConfigDict(env_file=('.env', '.env.local'), env_prefix='GATEWAY_', extra='ignore')

    min_delay: float = 2.0
    max_delay: float = 5.0
    success_rate: float = 0.9


settings = Settings()
mock_gateway = MockGatewaySettings()
