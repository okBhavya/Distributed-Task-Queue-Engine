from typing import Any

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Global configuration settings loaded from environment or .env file."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # Core Connections
    redis_url: str = "redis://localhost:6379/0"
    redis_socket_timeout: float = 5.0
    redis_socket_connect_timeout: float = 5.0
    redis_max_connections: int = 50
    database_url: str = "postgresql+asyncpg://postgres:postgres@localhost:5432/tqe"
    db_pool_size: int = 10
    db_max_overflow: int = 20
    db_pool_timeout: float = 30.0

    # Logging
    log_level: str = "INFO"
    log_format: str = "text"

    # Worker Settings
    worker_concurrency: int = 20
    worker_queues: list[str] = Field(default_factory=lambda: ["default"])
    worker_heartbeat_interval: float = 2.0
    worker_lease_duration: float = 10.0
    worker_max_memory_mb: int = 120

    # Scheduler Settings
    scheduler_lock_ttl: float = 10.0
    scheduler_poll_interval: float = 0.5
    scheduler_reconcile_interval: float = 10.0
    scheduler_reconcile_grace_period: float = 30.0
    scheduler_prune_interval: float = 60.0

    # Persister Settings
    persister_batch_size: int = 100
    persister_poll_interval: float = 0.2

    # API and Admission Control Settings
    api_host: str = "0.0.0.0"
    api_port: int = 8000
    max_queue_depth: int = 100_000
    max_payload_bytes: int = 1_048_576

    @field_validator("worker_queues", mode="before")
    @classmethod
    def parse_queues(cls, v: Any) -> list[str]:
        if isinstance(v, str):
            return [q.strip() for q in v.split(",") if q.strip()]
        if isinstance(v, list):
            return v
        return ["default"]


settings = Settings()
