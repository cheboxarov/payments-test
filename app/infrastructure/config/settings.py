from pydantic_settings import BaseSettings, SettingsConfigDict
from typing import Self


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="APP_", env_file=".env", extra="ignore")

    api_key: str
    database_url: str
    rabbit_url: str
    outbox_batch_size: int = 100
    outbox_claim_ttl_seconds: int = 30
    relay_poll_interval_seconds: int = 1
    webhook_timeout_seconds: int = 5

    @classmethod
    def from_env(cls) -> Self:
        return cls()  # type: ignore[call-arg]
