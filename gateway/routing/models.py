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
from typing import Literal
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

    # Secure by default: a route is private unless explicitly marked public.
    public: bool = False
    roles: tuple[Role, ...] = ()
    write_roles: tuple[Role, ...] = ()

    @model_validator(mode="before")
    @classmethod
    def _single_url_is_one_instance(cls, data: object) -> object:
        """``upstream_url`` is shorthand for ``instances=[{"url": upstream_url}]``."""
        if isinstance(data, dict):
            has_url, has_instances = bool(data.get("upstream_url")), bool(data.get("instances"))
            if has_url == has_instances:
                raise ValueError("give exactly one of upstream_url or instances")
            if has_url:
                data = {**data, "instances": [{"url": data["upstream_url"]}]}
        return data

    @model_validator(mode="after")
    def _check_consistency(self) -> "ServiceRoute":
        if self.public and (self.roles or self.write_roles):
            raise ValueError("a public route cannot require roles")
        urls = [instance.url for instance in self.instances]
        if len(urls) != len(set(urls)):
            raise ValueError("instance URLs must be unique within a route")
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
