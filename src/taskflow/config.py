from pydantic import Field, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    app_env: str = "development"
    app_host: str = "0.0.0.0"
    app_port: int = 8000
    metrics_port: int = 9100
    log_level: str = "INFO"
    database_url: str = "postgresql+asyncpg://taskflow:taskflow@localhost:5432/taskflow"
    redis_url: str = "redis://localhost:6379/0"
    jwt_secret: str = "change-me-in-development"
    jwt_algorithm: str = "HS256"
    worker_concurrency: int = 4
    worker_poll_interval_seconds: float = 0.1
    worker_heartbeat_interval_seconds: float = 5
    worker_heartbeat_ttl_seconds: float = 15
    worker_execution_lease_seconds: float = 30
    worker_lease_renew_interval_seconds: float = 10
    worker_execution_timeout_seconds: float = 60
    worker_stale_after_seconds: float = 120
    worker_recovery_idle_seconds: float = 30
    worker_recovery_check_interval_seconds: float = 5
    scheduler_poll_interval_seconds: float = 1
    scheduler_recovery_interval_seconds: float = 30
    scheduler_lease_seconds: float = 30
    scheduler_batch_size: int = 100
    retry_max_attempts: int = 3
    retry_base_delay_seconds: float = 1
    retry_max_delay_seconds: float = 300
    retry_jitter_ratio: float = 0.2
    api_rate_limit_per_minute: int = Field(default=120, ge=1)
    webhook_timeout_seconds: float = 10
    webhook_poll_interval_seconds: float = 1
    webhook_batch_size: int = 100
    webhook_max_attempts: int = 8
    webhook_retry_base_seconds: float = 2
    webhook_retry_max_seconds: float = 300
    webhook_claim_timeout_seconds: float = 60

    @model_validator(mode="after")
    def production_requires_strong_jwt_secret(self) -> "Settings":
        if self.app_env.lower() == "production" and (
            len(self.jwt_secret) < 32 or self.jwt_secret.startswith("replace-with-")
        ):
            raise ValueError("production JWT_SECRET must be a non-placeholder value of 32+ chars")
        return self


settings = Settings()
