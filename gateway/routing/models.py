"""The definition of a routable backend service.

One model serves both the startup configuration (``GATEWAY_SERVICES``) and the
admin API, so a route is validated the same way no matter how it is registered.

Routing rule: a request whose path starts with ``prefix`` is forwarded to
``upstream_url`` with the prefix *replaced* by the upstream URL's path::

    prefix       = /api/users
    upstream_url = http://127.0.0.1:8001/users

    GET /api/users/7?x=1  ->  GET http://127.0.0.1:8001/users/7?x=1

To forward the path unchanged, give the upstream URL the same path as the prefix.

A service may run as several instances. ``upstream_url`` is shorthand for a
single instance; ``instances`` lists several, each with a full URL (same
rules) and a weight. Requests are spread across the healthy instances by the
route's ``load_balancing`` strategy.

Access policy (enforced by ``gateway.auth.policy``): routes require an
authenticated caller unless ``public`` is set; ``roles`` restricts every
method and ``write_roles`` additionally restricts unsafe methods.
"""

import re
from typing import Any, Literal
from urllib.parse import urlsplit

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from gateway.auth.models import Role

# Paths owned by the gateway itself. A service may not claim them, otherwise a
# registration could hijack the health probe or the admin API.
RESERVED_PREFIXES = frozenset({"admin", "auth", "health", "docs", "redoc", "openapi.json"})

LoadBalancingStrategy = Literal["round_robin", "weighted_round_robin", "least_connections"]
CacheScope = Literal["user", "shared"]

_SEGMENT = r"[A-Za-z0-9_~-][A-Za-z0-9._~-]*"


def validate_upstream_url(value: str) -> str:
    parts = urlsplit(value)
    if parts.scheme not in {"http", "https"}:
        raise ValueError("upstream URL must use http or https")
    if not parts.hostname:
        raise ValueError("upstream URL must include a host")
    if parts.username or parts.password:
        raise ValueError("upstream URL must not embed credentials")
    if parts.query or parts.fragment:
        raise ValueError("upstream URL must not include a query string or fragment")
    try:
        parts.port  # noqa: B018 - raises ValueError for an out-of-range port
    except ValueError as exc:
        raise ValueError("upstream URL has an invalid port") from exc
    return value.rstrip("/")


class UpstreamInstance(BaseModel):
    model_config = ConfigDict(frozen=True)

    url: str = Field(max_length=500)
    # Relative share of traffic under weighted round robin, and the divisor
    # for least connections (a weight-2 instance is expected to handle twice
    # the concurrent load).
    weight: int = Field(default=1, ge=1, le=1000)

    @field_validator("url")
    @classmethod
    def _validate_url(cls, value: str) -> str:
        return validate_upstream_url(value)
_PREFIX_PATTERN = re.compile(rf"^(/{_SEGMENT})+$")


class CircuitBreakerConfig(BaseModel):
    """When to stop calling a failing service, and when to try again."""

    model_config = ConfigDict(frozen=True)

    enabled: bool = True
    failure_threshold: int = Field(default=5, ge=1, le=1000, description="Consecutive failures that trip it")
    failure_rate_threshold: float = Field(default=0.5, gt=0, le=1, description="Failure share of the window that trips it")
    window_size: int = Field(default=20, ge=1, le=1000)
    minimum_calls: int = Field(default=10, ge=1, le=1000, description="Calls in the window before the rate counts")
    recovery_timeout_seconds: float = Field(default=10, gt=0, le=3600)
    max_recovery_timeout_seconds: float = Field(default=120, gt=0, le=86_400)
    half_open_max_calls: int = Field(default=1, ge=1, le=100)
    success_threshold: int = Field(default=2, ge=1, le=100)
    # Statuses counted as service failures (4xx are the client's fault and never count).
    failure_status_codes: tuple[int, ...] = (500, 502, 503, 504)

    @model_validator(mode="after")
    def _consistent(self) -> "CircuitBreakerConfig":
        if self.minimum_calls > self.window_size:
            raise ValueError("minimum_calls cannot exceed window_size")
        if self.max_recovery_timeout_seconds < self.recovery_timeout_seconds:
            raise ValueError("max_recovery_timeout_seconds must be >= recovery_timeout_seconds")
        if any(not 500 <= code <= 599 for code in self.failure_status_codes):
            raise ValueError("failure_status_codes must be 5xx")
        return self


class RetryConfig(BaseModel):
    """Retries are only ever made when they cannot duplicate a side effect (see resilience/retry.py)."""

    model_config = ConfigDict(frozen=True)

    attempts: int = Field(default=2, ge=1, le=5, description="Total attempts including the first; 1 disables retries")
    backoff_initial_ms: int = Field(default=50, ge=0, le=10_000)
    backoff_max_ms: int = Field(default=1000, ge=0, le=60_000)
    retry_on_status: tuple[int, ...] = (502, 503, 504)
    budget_ratio: float = Field(default=0.2, ge=0, le=1, description="Max retries per request over a 10 s window")
    budget_min_per_window: int = Field(default=3, ge=0, le=1000)

    @field_validator("retry_on_status")
    @classmethod
    def _server_errors_only(cls, value: tuple[int, ...]) -> tuple[int, ...]:
        if any(not 500 <= code <= 599 for code in value):
            raise ValueError("retry_on_status must be 5xx codes")
        return value


class FallbackConfig(BaseModel):
    """Static answer served when the service is unavailable (circuit open, no healthy
    instance, or every attempt failed to get a response)."""

    model_config = ConfigDict(frozen=True)

    status_code: int = Field(default=200, ge=200, le=599)
    body: Any = None  # any JSON value
    headers: dict[str, str] = Field(default_factory=dict)


class ServiceRoute(BaseModel):
    # Frozen: a route is replaced, never edited in place, so a request that has
    # already resolved a route cannot see it change halfway through.
    model_config = ConfigDict(frozen=True)

    name: str = Field(min_length=1, max_length=64, pattern=r"^[a-z0-9][a-z0-9-]*$")
    prefix: str = Field(max_length=200)
    upstream_url: str | None = Field(default=None, max_length=500)
    instances: tuple[UpstreamInstance, ...] = Field(default=(), max_length=100)
    timeout_seconds: float | None = Field(default=None, gt=0, le=300)

    # Traffic management
    load_balancing: LoadBalancingStrategy = "round_robin"
    health_check_path: str = Field(default="/health", pattern=r"^/[A-Za-z0-9._~/-]*$", max_length=200)
    # Concurrency cap across all instances (request throttling). None: no cap.
    max_concurrent_requests: int | None = Field(default=None, ge=1, le=100_000)

    # Response caching (GET 200 only). None: not cached.
    cache_ttl_seconds: int | None = Field(default=None, ge=1, le=86_400)
    # "user": one cache entry per caller (safe default for personalised data).
    # "shared": one entry for everyone; only for responses identical for all callers.
    cache_scope: CacheScope = "user"
    # Keep entries this much longer than cache_ttl_seconds, to serve as a
    # fallback (stale-if-error, RFC 5861) while the service is unavailable.
    cache_stale_if_error_seconds: int | None = Field(default=None, ge=1, le=604_800)

    # Fault tolerance
    circuit_breaker: CircuitBreakerConfig = Field(default_factory=CircuitBreakerConfig)
    retry: RetryConfig = Field(default_factory=RetryConfig)
    fallback: FallbackConfig | None = None
    # Deadline for the whole exchange including retries and backoff. None: attempts x timeout.
    total_timeout_seconds: float | None = Field(default=None, gt=0, le=600)

    # Secure by default: a route is private unless explicitly marked public.
    public: bool = False
    roles: tuple[Role, ...] = ()
    write_roles: tuple[Role, ...] = ()

    @model_validator(mode="before")
    @classmethod
    def _single_url_is_one_instance(cls, data: object) -> object:
        """``upstream_url`` is shorthand for ``instances=[{"url": upstream_url}]``.

        Both may be present when they agree, which is exactly what a serialised
        route contains: a route must survive a round trip through its own JSON
        (database storage, or GET then PUT through the admin API).
        """
        if isinstance(data, dict):
            url, instances = data.get("upstream_url"), data.get("instances")
            if not url and not instances:
                raise ValueError("give upstream_url or instances")
            if url and instances:
                listed = [i.get("url") if isinstance(i, dict) else getattr(i, "url", None) for i in instances]
                if len(listed) != 1 or str(listed[0]).rstrip("/") != str(url).rstrip("/"):
                    raise ValueError("give exactly one of upstream_url or instances")
            elif url:
                data = {**data, "instances": [{"url": url}]}
        return data

    @model_validator(mode="after")
    def _check_consistency(self) -> "ServiceRoute":
        if self.public and (self.roles or self.write_roles):
            raise ValueError("a public route cannot require roles")
        urls = [instance.url for instance in self.instances]
        if len(urls) != len(set(urls)):
            raise ValueError("instance URLs must be unique within a route")
        if self.cache_stale_if_error_seconds is not None and self.cache_ttl_seconds is None:
            raise ValueError("cache_stale_if_error_seconds needs cache_ttl_seconds")
        return self

    def instance_by_url(self, url: str) -> UpstreamInstance | None:
        return next((instance for instance in self.instances if instance.url == url), None)

    @field_validator("prefix")
    @classmethod
    def _validate_prefix(cls, value: str) -> str:
        value = value.rstrip("/") if value != "/" else value
        if not _PREFIX_PATTERN.fullmatch(value):
            raise ValueError(
                "prefix must look like '/segment[/segment...]' using letters, digits and '._~-' "
                "(no trailing slash, no empty, '.' or '..' segments)"
            )
        segments = value.split("/")[1:]
        if any(segment in {".", ".."} for segment in segments):
            raise ValueError("prefix must not contain '.' or '..' segments")
        if segments[0] in RESERVED_PREFIXES:
            raise ValueError(f"prefix '/{segments[0]}' is reserved by the gateway")
        return value

    @field_validator("upstream_url")
    @classmethod
    def _validate_upstream_url(cls, value: str | None) -> str | None:
        return None if value is None else validate_upstream_url(value)
