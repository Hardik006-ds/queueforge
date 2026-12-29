"""All settings in one place, read from environment variables."""

import os
from dataclasses import dataclass


# frozen=True stops code from changing settings by accident while running
@dataclass(frozen=True)
class Settings:
    redis_url: str
    default_max_attempts: int
    retry_base_delay_seconds: float
    retry_max_delay_seconds: float
    lease_seconds: float
    idempotency_window_seconds: int


def load_settings() -> Settings:
    """Read settings from the environment, using safe defaults for anything missing."""
    lease_seconds = float(os.getenv("LEASE_SECONDS", "30"))
    if lease_seconds < 1:
        raise ValueError("LEASE_SECONDS must be at least 1, or healthy jobs would be reaped")

    # 86400 seconds is one day
    idempotency_window_seconds = int(os.getenv("IDEMPOTENCY_WINDOW_SECONDS", "86400"))
    if idempotency_window_seconds < 1:
        raise ValueError("IDEMPOTENCY_WINDOW_SECONDS must be at least 1")

    return Settings(
        redis_url=os.getenv("REDIS_URL", "redis://localhost:6379/0"),
        default_max_attempts=int(os.getenv("DEFAULT_MAX_ATTEMPTS", "3")),
        retry_base_delay_seconds=float(os.getenv("RETRY_BASE_DELAY_SECONDS", "2")),
        retry_max_delay_seconds=float(os.getenv("RETRY_MAX_DELAY_SECONDS", "60")),
        lease_seconds=lease_seconds,
        idempotency_window_seconds=idempotency_window_seconds,
    )


settings = load_settings()
