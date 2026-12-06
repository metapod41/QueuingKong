"""The definition of a routable backend service.

One model serves both the startup configuration (``GATEWAY_SERVICES``) and the
admin API, so a route is validated the same way no matter how it is registered.

Routing rule: a request whose path starts with ``prefix`` is forwarded to
``upstream_url`` with the prefix *replaced* by the upstream URL's path::

    prefix       = /api/users
    upstream_url = http://127.0.0.1:8001/users

    GET /api/users/7?x=1  ->  GET http://127.0.0.1:8001/users/7?x=1

To forward the path unchanged, give the upstream URL the same path as the prefix.

Access policy (enforced by ``gateway.auth.policy``): routes require an
authenticated caller unless ``public`` is set; ``roles`` restricts every
method and ``write_roles`` additionally restricts unsafe methods.
"""

import re
from urllib.parse import urlsplit

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from gateway.auth.models import Role

# Paths owned by the gateway itself. A service may not claim them, otherwise a
# registration could hijack the health probe or the admin API.
RESERVED_PREFIXES = frozenset({"admin", "auth", "health", "docs", "redoc", "openapi.json"})

_SEGMENT = r"[A-Za-z0-9_~-][A-Za-z0-9._~-]*"
_PREFIX_PATTERN = re.compile(rf"^(/{_SEGMENT})+$")


class ServiceRoute(BaseModel):
    # Frozen: a route is replaced, never edited in place, so a request that has
    # already resolved a route cannot see it change halfway through.
    model_config = ConfigDict(frozen=True)

    name: str = Field(min_length=1, max_length=64, pattern=r"^[a-z0-9][a-z0-9-]*$")
    prefix: str = Field(max_length=200)
    upstream_url: str = Field(max_length=500)
    timeout_seconds: float | None = Field(default=None, gt=0, le=300)

    # Secure by default: a route is private unless explicitly marked public.
    public: bool = False
    roles: tuple[Role, ...] = ()
    write_roles: tuple[Role, ...] = ()

    @model_validator(mode="after")
    def _public_routes_have_no_roles(self) -> "ServiceRoute":
        if self.public and (self.roles or self.write_roles):
            raise ValueError("a public route cannot require roles")
        return self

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
    def _validate_upstream_url(cls, value: str) -> str:
        parts = urlsplit(value)
        if parts.scheme not in {"http", "https"}:
            raise ValueError("upstream_url must use http or https")
        if not parts.hostname:
            raise ValueError("upstream_url must include a host")
        if parts.username or parts.password:
            raise ValueError("upstream_url must not embed credentials")
        if parts.query or parts.fragment:
            raise ValueError("upstream_url must not include a query string or fragment")
        try:
            parts.port  # noqa: B018 - raises ValueError for an out-of-range port
        except ValueError as exc:
            raise ValueError("upstream_url has an invalid port") from exc
        return value.rstrip("/")
