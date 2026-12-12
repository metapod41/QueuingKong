from functools import lru_cache
from typing import Literal

from pydantic import Field, SecretStr, field_validator, model_validator
from pydantic_settings import SettingsConfigDict

from core.config import BaseServiceSettings, Port
from gateway.auth.models import Role
from gateway.auth.schemas import PASSWORD_MIN_LENGTH
from gateway.rate_limiting.rates import RateSetting
from gateway.routing.models import ServiceRoute

# An HMAC key must be at least as long as the hash output (RFC 7518 section 3.2).
JWT_SECRET_MIN_LENGTH = {"HS256": 32, "HS384": 48, "HS512": 64}

DEFAULT_SERVICES = [
    ServiceRoute(name="user-service", prefix="/api/users", upstream_url="http://127.0.0.1:8001/users"),
    # Any signed-in user can browse the catalogue; only admins can change it.
    ServiceRoute(
        name="product-service",
        prefix="/api/products",
        upstream_url="http://127.0.0.1:8002/products",
        write_roles=(Role.ADMIN,),
    ),
    ServiceRoute(
        name="notification-service",
        prefix="/api/notifications",
        upstream_url="http://127.0.0.1:8003/notifications",
    ),
]


class GatewaySettings(BaseServiceSettings):
    model_config = SettingsConfigDict(env_prefix="GATEWAY_")

    service_name: str = "gateway"
    port: Port = 8000

    # Routes registered at startup. Override with a JSON list, e.g.
    # GATEWAY_SERVICES='[{"name":"user-service","prefix":"/api/users","upstream_url":"http://users:8001/users"}]'
    services: list[ServiceRoute] = Field(default_factory=lambda: list(DEFAULT_SERVICES))

    # Upstream HTTP client
    upstream_timeout_seconds: float = Field(default=10.0, gt=0, le=300)
    upstream_connect_timeout_seconds: float = Field(default=3.0, gt=0, le=60)
    upstream_max_connections: int = Field(default=100, ge=1, le=10_000)
    upstream_max_keepalive_connections: int = Field(default=100, ge=0, le=10_000)

    # Authentication
    # Signing key for access tokens. Required outside development and testing;
    # generate one with: python -c "import secrets; print(secrets.token_urlsafe(48))"
    jwt_secret_key: SecretStr | None = None
    jwt_algorithm: Literal["HS256", "HS384", "HS512"] = "HS256"
    jwt_issuer: str = "queuingkong-gateway"
    jwt_audience: str = "queuingkong"
    access_token_ttl_minutes: int = Field(default=15, ge=1, le=1440)
    allow_self_registration: bool = True
    # Creates the first admin at startup if that username does not exist yet.
    bootstrap_admin_username: str | None = Field(default=None, pattern=r"^[A-Za-z0-9_.-]{3,32}$")
    bootstrap_admin_password: SecretStr | None = None

    # Redis (shared state for every gateway instance)
    # May embed a password (redis://:secret@host:6379/0); it is never logged.
    redis_url: str = "redis://127.0.0.1:6379/0"
    redis_socket_timeout_seconds: float = Field(default=0.5, gt=0, le=10)
    redis_connect_timeout_seconds: float = Field(default=1.0, gt=0, le=10)
    redis_max_connections: int = Field(default=50, ge=1, le=10_000)

    # Rate limiting
    rate_limit_enabled: bool = True
    rate_limit_algorithm: Literal["fixed_window", "sliding_window", "token_bucket"] = "sliding_window"
    rate_limit_anonymous: RateSetting = "60/minute"
    rate_limit_user: RateSetting = "600/minute"
    rate_limit_api_key: RateSetting = "1200/minute"
    rate_limit_login_ip: RateSetting = "20/minute"
    rate_limit_login_account: RateSetting = "5/minute"
    rate_limit_register_ip: RateSetting = "10/hour"
    # true: allow traffic when Redis is unreachable; false: reject it with 503.
    rate_limit_fail_open: bool = True
    rate_limit_key_prefix: str = Field(default="qk:rl", pattern=r"^[A-Za-z0-9:_-]{1,32}$")
    # How many reverse proxies we operate in front of the gateway. Client IPs
    # are read from X-Forwarded-For only that many hops deep; 0 ignores the header.
    trusted_proxy_hops: int = Field(default=0, ge=0, le=5)

    # Upstream health checks (active probing; passive ejection on connect errors/timeouts)
    health_check_enabled: bool = True
    health_check_interval_seconds: float = Field(default=5.0, ge=0.5, le=300)
    health_check_timeout_seconds: float = Field(default=2.0, gt=0, le=60)
    # Consecutive results needed to change state (hysteresis against flapping).
    health_check_healthy_threshold: int = Field(default=2, ge=1, le=10)
    health_check_unhealthy_threshold: int = Field(default=2, ge=1, le=10)

    # Response caching (enabled per route with cache_ttl_seconds)
    cache_enabled: bool = True
    cache_max_body_bytes: int = Field(default=1_048_576, ge=1024, le=10_485_760)
    cache_key_prefix: str = Field(default="qk:cache", pattern=r"^[A-Za-z0-9:_-]{1,32}$")

    # Abusive-client detection: `threshold` strikes (429s, invalid credentials)
    # within `window` seconds block the client for `block` seconds.
    abuse_detection_enabled: bool = True
    abuse_strike_threshold: int = Field(default=20, ge=2, le=10_000)
    abuse_window_seconds: int = Field(default=300, ge=10, le=86_400)
    abuse_block_seconds: int = Field(default=900, ge=10, le=604_800)
    abuse_key_prefix: str = Field(default="qk:abuse", pattern=r"^[A-Za-z0-9:_-]{1,32}$")

    # PostgreSQL. Unset: in-memory storage, allowed only in development and
    # testing (data is lost on restart and not shared between instances).
    # e.g. postgresql+asyncpg://user:password@host:5432/queuingkong
    database_url: SecretStr | None = None
    database_pool_size: int = Field(default=10, ge=1, le=200)
    database_max_overflow: int = Field(default=10, ge=0, le=200)
    database_pool_timeout_seconds: float = Field(default=5.0, gt=0, le=60)
    database_statement_timeout_ms: int = Field(default=5000, ge=100, le=600_000)
    # How long user and API-key lookups are cached per gateway process. Changes
    # made on *other* gateway instances take up to this long to apply here.
    auth_cache_seconds: float = Field(default=5.0, ge=0, le=300)
    # How often each gateway checks the database for registry changes made elsewhere.
    registry_sync_interval_seconds: float = Field(default=5.0, ge=0.5, le=300)
    # API usage history (one row per proxied request, written in batches).
    usage_recording_enabled: bool = True
    usage_flush_interval_seconds: float = Field(default=2.0, ge=0.1, le=60)
    usage_batch_size: int = Field(default=500, ge=1, le=10_000)
    usage_buffer_limit: int = Field(default=10_000, ge=100, le=1_000_000)

    # Analytics and audit (Brick 9). Analytics queries scan the usage table, so
    # the time window one request may cover is capped.
    analytics_max_window_days: int = Field(default=31, ge=1, le=366)
    audit_log_enabled: bool = True

    # Concurrency and load shedding (proxied traffic)
    # At most this many requests are in flight (until their responses finish
    # streaming); up to admission_queue_size more wait FIFO, each for at most
    # admission_queue_timeout_ms; everything beyond gets 503 at once.
    max_in_flight_requests: int = Field(default=1000, ge=1, le=100_000)
    admission_queue_size: int = Field(default=500, ge=0, le=100_000)
    admission_queue_timeout_ms: int = Field(default=1000, ge=0, le=60_000)
    # Deadline for routes without total_timeout_seconds (never shorter than the
    # route's own attempt timeout).
    request_timeout_seconds: float = Field(default=30.0, gt=0, le=600)
    # Concurrent cache misses for the same entry wait for one upstream fetch.
    request_coalescing_enabled: bool = True
    coalescing_wait_seconds: float = Field(default=5.0, gt=0, le=60)
    # Independent upstream HTTP clients (connection pools), used round-robin.
    # One client contends under high concurrency (measured in Brick 8);
    # connection limits are split evenly between them.
    upstream_client_shards: int = Field(default=8, ge=1, le=64)
    # Idle upstream connections are closed after this long.
    upstream_keepalive_expiry_seconds: float = Field(default=5.0, ge=0, le=300)
    # Event-loop lag monitoring (detects blocking code).
    loop_monitor_enabled: bool = True
    loop_lag_warning_ms: float = Field(default=100.0, gt=0, le=60_000)

    # Fault tolerance. Per-route breaker, retry and fallback settings live on each
    # route; these switches turn the mechanisms on or off for the whole gateway.
    circuit_breakers_enabled: bool = True
    retries_enabled: bool = True
    # Breaker around Redis (rate limits, cache, abuse): skip Redis entirely after
    # this many consecutive failures, retrying after the recovery period.
    redis_circuit_breaker_enabled: bool = True
    redis_circuit_failure_threshold: int = Field(default=3, ge=1, le=100)
    redis_circuit_recovery_seconds: float = Field(default=5.0, gt=0, le=300)

    @field_validator(
        "jwt_secret_key", "bootstrap_admin_username", "bootstrap_admin_password", "database_url", mode="before"
    )
    @classmethod
    def _blank_means_unset(cls, value: object) -> object:
        # "GATEWAY_JWT_SECRET_KEY=" in an env file means "not configured",
        # not "configured as an empty string".
        return None if isinstance(value, str) and not value.strip() else value

    @model_validator(mode="after")
    def _check_pool_sizes(self) -> "GatewaySettings":
        if self.upstream_max_keepalive_connections > self.upstream_max_connections:
            raise ValueError("upstream_max_keepalive_connections cannot exceed upstream_max_connections")
        return self

    @model_validator(mode="after")
    def _check_auth(self) -> "GatewaySettings":
        if self.jwt_secret_key is None:
            if self.environment not in ("development", "testing"):
                raise ValueError(f"jwt_secret_key is required when environment is '{self.environment}'")
        elif len(self.jwt_secret_key.get_secret_value()) < (minimum := JWT_SECRET_MIN_LENGTH[self.jwt_algorithm]):
            raise ValueError(f"jwt_secret_key must be at least {minimum} characters for {self.jwt_algorithm}")

        if self.database_url is None and self.environment not in ("development", "testing"):
            raise ValueError(f"database_url is required when environment is '{self.environment}'")
        if (self.bootstrap_admin_username is None) != (self.bootstrap_admin_password is None):
            raise ValueError("set both bootstrap_admin_username and bootstrap_admin_password, or neither")
        if self.bootstrap_admin_password is not None:
            # Same rules as any other account (see gateway.auth.schemas.NewPassword).
            password = self.bootstrap_admin_password.get_secret_value()
            if len(password) < PASSWORD_MIN_LENGTH:
                raise ValueError(f"bootstrap_admin_password must be at least {PASSWORD_MIN_LENGTH} characters")
            if self.bootstrap_admin_username and self.bootstrap_admin_username.lower() in password.lower():
                raise ValueError("bootstrap_admin_password must not contain the username")
        return self


@lru_cache
def get_settings() -> GatewaySettings:
    return GatewaySettings()
