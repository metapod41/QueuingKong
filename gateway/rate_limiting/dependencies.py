"""FastAPI dependencies that apply rate limits to the gateway's own endpoints.

Proxied routes are limited in ``ProxyRoute`` instead, because they are not
FastAPI endpoints. Both paths call the same ``RateLimitService``.
"""

from typing import Annotated

from fastapi import Depends, Request, Response

from gateway.auth.dependencies import get_optional_principal
from gateway.auth.models import Principal
from gateway.rate_limiting.identity import client_ip
from gateway.rate_limiting.service import RateLimitService, rate_limit_headers


def get_rate_limits(request: Request) -> RateLimitService:
    return request.app.state.rate_limits


def request_ip(request: Request) -> str:
    return client_ip(request, request.app.state.settings.trusted_proxy_hops)


async def enforce_rate_limit(
    request: Request,
    response: Response,
    principal: Annotated[Principal | None, Depends(get_optional_principal)],
) -> None:
    """Count the request against its caller's tier and add X-RateLimit-* headers.

    ``get_optional_principal`` is cached per request by FastAPI, so endpoints
    that also depend on the current principal don't authenticate twice.
    """
    from gateway.abuse.hooks import ensure_not_blocked  # local import: abuse builds on rate limiting

    await ensure_not_blocked(request, principal)
    result = await get_rate_limits(request).check_request(principal, request_ip(request))
    if result is not None:
        response.headers.update(rate_limit_headers(result))


RateLimited = Depends(enforce_rate_limit)
