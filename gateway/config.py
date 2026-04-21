from pydantic_settings import BaseSettings
from pydantic import Field


class Settings(BaseSettings):
    # Database (PostgreSQL)
    database_url: str = Field(default="postgresql+asyncpg://postgres:postgres@db:5432/jobqueue")

    # Redis
    redis_url: str = Field(default="redis://redis:6379/0")
    job_queue_key: str = Field(default="jobs:pending")
    dlq_key: str = Field(default="jobs:dead_letter")

    # Auth
    jwt_secret: str = Field(default="change-me-in-production-please")
    jwt_algorithm: str = Field(default="HS256")
    jwt_expire_minutes: int = Field(default=60)

    # Rate limiting
    rate_limit_per_minute: int = Field(default=60)

    # Worker
    max_retries: int = Field(default=3)
    initial_retry_delay_seconds: float = Field(default=1.0)
    retry_backoff_multiplier: float = Field(default=2.0)

    class Config:
        env_file = ".env"


settings = Settings()
