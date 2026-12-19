from functools import lru_cache
import redis
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    redis_url: str = "redis://localhost:6379/0"
    default_queue: str = "dag:queue:default"
    dead_letter_queue: str = "dag:queue:dlq"
    default_max_retries: int = 3
    retry_base_delay_sec: float = 1.0
    retry_max_delay_sec: float = 60.0
    worker_heartbeat_ttl_sec: int = 30
    worker_poll_timeout_sec: int = 5


@lru_cache
def get_settings() -> Settings:
    return Settings()


@lru_cache
def get_redis_client() -> redis.Redis:
    settings = get_settings()
    url = (settings.redis_url or "").strip().strip('"').strip("'")
    if not url.startswith(("redis://", "rediss://", "unix://")):
        raise ValueError(
            f"Invalid REDIS_URL ({url!r}). Set REDIS_URL to a redis:// or rediss:// URL."
        )
    return redis.Redis.from_url(url, decode_responses=True)
