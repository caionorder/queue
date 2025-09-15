"""
Configuration module for the queue microservice.
"""
import os
from typing import Optional, Dict, Any
from functools import lru_cache
from pydantic_settings import BaseSettings
from pydantic import Field, validator


class Settings(BaseSettings):
    """Application settings with validation."""

    # Redis Configuration
    redis_host: str = Field(default="localhost", env="REDIS_HOST")
    redis_port: int = Field(default=6379, env="REDIS_PORT")
    redis_db: int = Field(default=0, env="REDIS_DB")
    redis_password: Optional[str] = Field(default=None, env="REDIS_PASSWORD")

    # Celery Configuration
    celery_broker_url: str = Field(
        default="redis://localhost:6379/0",
        env="CELERY_BROKER_URL"
    )
    celery_result_backend: str = Field(
        default="redis://localhost:6379/1",
        env="CELERY_RESULT_BACKEND"
    )
    celery_task_time_limit: int = Field(default=300, env="CELERY_TASK_TIME_LIMIT")
    celery_task_soft_time_limit: int = Field(default=240, env="CELERY_TASK_SOFT_TIME_LIMIT")
    celery_worker_concurrency: int = Field(default=4, env="CELERY_WORKER_CONCURRENCY")
    celery_worker_prefetch_multiplier: int = Field(default=2, env="CELERY_WORKER_PREFETCH_MULTIPLIER")

    # Database Configuration
    database_url: str = Field(
        default="mysql+pymysql://CHANGE_ME:CHANGE_ME@localhost:3306/CHANGE_ME",
        env="DATABASE_URL"
    )
    database_pool_size: int = Field(default=10, env="DATABASE_POOL_SIZE")
    database_max_overflow: int = Field(default=20, env="DATABASE_MAX_OVERFLOW")

    # API Configuration
    api_host: str = Field(default="0.0.0.0", env="API_HOST")
    api_port: int = Field(default=8000, env="API_PORT")
    api_key: str = Field(default="CHANGE_ME_SECURE_KEY", env="API_KEY")
    api_rate_limit: int = Field(default=100, env="API_RATE_LIMIT")
    api_rate_limit_period: int = Field(default=60, env="API_RATE_LIMIT_PERIOD")

    # Facebook Configuration
    facebook_api_url: str = Field(
        default="https://graph.facebook.com/v18.0",
        env="FACEBOOK_API_URL"
    )
    facebook_access_token: str = Field(default="", env="FACEBOOK_ACCESS_TOKEN")
    facebook_verify_token: str = Field(default="", env="FACEBOOK_VERIFY_TOKEN")
    facebook_rate_limit: int = Field(default=200, env="FACEBOOK_RATE_LIMIT")
    facebook_rate_limit_period: int = Field(default=60, env="FACEBOOK_RATE_LIMIT_PERIOD")

    # Webhook Configuration
    webhook_url: str = Field(default="", env="WEBHOOK_URL")
    webhook_timeout: int = Field(default=30, env="WEBHOOK_TIMEOUT")
    webhook_max_retries: int = Field(default=3, env="WEBHOOK_MAX_RETRIES")
    webhook_retry_delay: int = Field(default=5, env="WEBHOOK_RETRY_DELAY")

    # Monitoring Configuration
    sentry_dsn: Optional[str] = Field(default=None, env="SENTRY_DSN")
    flower_basic_auth: str = Field(default="admin:password", env="FLOWER_BASIC_AUTH")
    flower_port: int = Field(default=5555, env="FLOWER_PORT")

    # Logging Configuration
    log_level: str = Field(default="INFO", env="LOG_LEVEL")
    log_format: str = Field(default="json", env="LOG_FORMAT")

    # Dead Letter Queue Configuration
    dlq_max_retries: int = Field(default=3, env="DLQ_MAX_RETRIES")
    dlq_retry_delay: int = Field(default=60, env="DLQ_RETRY_DELAY")
    dlq_retention_days: int = Field(default=30, env="DLQ_RETENTION_DAYS")

    class Config:
        env_file = ".env"
        case_sensitive = False

    @validator("log_level")
    def validate_log_level(cls, v):
        """Validate log level."""
        valid_levels = ["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]
        if v.upper() not in valid_levels:
            raise ValueError(f"Invalid log level: {v}")
        return v.upper()

    @property
    def redis_url(self) -> str:
        """Build Redis URL from components."""
        if self.redis_password:
            return f"redis://:{self.redis_password}@{self.redis_host}:{self.redis_port}/{self.redis_db}"
        return f"redis://{self.redis_host}:{self.redis_port}/{self.redis_db}"

    @property
    def celery_config(self) -> Dict[str, Any]:
        """Get Celery configuration as dictionary."""
        return {
            "broker_url": self.celery_broker_url,
            "result_backend": self.celery_result_backend,
            "task_serializer": "json",
            "accept_content": ["json"],
            "result_serializer": "json",
            "timezone": "UTC",
            "enable_utc": True,
            "task_time_limit": self.celery_task_time_limit,
            "task_soft_time_limit": self.celery_task_soft_time_limit,
            "worker_prefetch_multiplier": self.celery_worker_prefetch_multiplier,
            "worker_max_tasks_per_child": 1000,
            "task_acks_late": True,
            "task_reject_on_worker_lost": True,
            "task_routes": {
                "app.tasks.facebook.*": {"queue": "facebook"},
                "app.tasks.webhooks.*": {"queue": "webhooks"},
                "app.tasks.dlq.*": {"queue": "dead_letter"},
            },
            "task_default_queue": "default",
            "task_default_exchange": "default",
            "task_default_routing_key": "default",
            "beat_schedule": {
                "cleanup-old-history": {
                    "task": "app.tasks.maintenance.cleanup_old_history",
                    "schedule": 86400.0,  # Daily
                },
                "process-dlq": {
                    "task": "app.tasks.maintenance.process_dead_letter_queue",
                    "schedule": 3600.0,  # Hourly
                },
            },
        }


@lru_cache()
def get_settings() -> Settings:
    """Get cached settings instance."""
    return Settings()


# Export settings instance
settings = get_settings()