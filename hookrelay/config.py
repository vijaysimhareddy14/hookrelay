"""12-factor configuration: everything comes from environment variables."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from functools import lru_cache


def _bool(name: str, default: bool) -> bool:
    return os.environ.get(name, str(default)).lower() in ("1", "true", "yes", "on")


@dataclass(frozen=True)
class Settings:
    env: str = field(default_factory=lambda: os.environ.get("HOOKRELAY_ENV", "development"))
    database_url: str = field(
        default_factory=lambda: os.environ.get(
            "DATABASE_URL", "postgresql+asyncpg://hookrelay@127.0.0.1:5433/hookrelay"
        )
    )
    redis_url: str = field(default_factory=lambda: os.environ.get("REDIS_URL", "redis://127.0.0.1:6380/0"))

    # Auth
    jwt_secret: str = field(default_factory=lambda: os.environ.get("JWT_SECRET", "dev-only-change-me-32-bytes-min!!"))
    jwt_access_ttl_s: int = field(default_factory=lambda: int(os.environ.get("JWT_ACCESS_TTL_S", "900")))
    jwt_refresh_ttl_s: int = field(default_factory=lambda: int(os.environ.get("JWT_REFRESH_TTL_S", "604800")))

    # Rate limiting (token bucket per API key)
    rate_limit_per_s: float = field(default_factory=lambda: float(os.environ.get("RATE_LIMIT_PER_S", "50")))
    rate_limit_burst: int = field(default_factory=lambda: int(os.environ.get("RATE_LIMIT_BURST", "100")))
    # Usage quota: max new events per tenant per UTC day (0 = unlimited).
    daily_event_quota: int = field(default_factory=lambda: int(os.environ.get("DAILY_EVENT_QUOTA", "0")))

    # Delivery
    delivery_timeout_s: float = field(default_factory=lambda: float(os.environ.get("DELIVERY_TIMEOUT_S", "10")))
    max_attempts: int = field(default_factory=lambda: int(os.environ.get("MAX_ATTEMPTS", "8")))
    backoff_base_s: float = field(default_factory=lambda: float(os.environ.get("BACKOFF_BASE_S", "5")))
    backoff_cap_s: float = field(default_factory=lambda: float(os.environ.get("BACKOFF_CAP_S", "21600")))
    breaker_threshold: int = field(default_factory=lambda: int(os.environ.get("BREAKER_THRESHOLD", "5")))
    breaker_cooldown_s: float = field(default_factory=lambda: float(os.environ.get("BREAKER_COOLDOWN_S", "60")))
    signature_tolerance_s: int = field(default_factory=lambda: int(os.environ.get("SIGNATURE_TOLERANCE_S", "300")))
    max_payload_bytes: int = field(default_factory=lambda: int(os.environ.get("MAX_PAYLOAD_BYTES", "262144")))

    # Retention: events whose deliveries are all finished are deleted after this many days (0 = keep forever).
    retention_days: int = field(default_factory=lambda: int(os.environ.get("RETENTION_DAYS", "30")))
    outbox_retention_hours: int = field(default_factory=lambda: int(os.environ.get("OUTBOX_RETENTION_HOURS", "24")))

    # SSRF protection: refuse webhook targets on private networks (off only for local dev/tests)
    allow_private_targets: bool = field(default_factory=lambda: _bool("ALLOW_PRIVATE_TARGETS", False))

    def __post_init__(self) -> None:
        # Hosting platforms hand out postgres:// URLs; SQLAlchemy's async driver needs +asyncpg.
        url = self.database_url
        for prefix in ("postgres://", "postgresql://"):
            if url.startswith(prefix):
                object.__setattr__(self, "database_url", "postgresql+asyncpg://" + url[len(prefix) :])

    def validate(self) -> None:
        if self.env == "production":
            if self.jwt_secret.startswith("dev-only") or len(self.jwt_secret) < 32:
                raise RuntimeError("JWT_SECRET must be set to a random value of at least 32 characters in production")
            if self.allow_private_targets:
                raise RuntimeError("ALLOW_PRIVATE_TARGETS must be off in production")


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    s = Settings()
    s.validate()
    return s
