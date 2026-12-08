"""Shared Redis connection management.

One ``redis.asyncio.Redis`` client per process holds a connection pool, which
is reused by every request. It is opened in the application lifespan and
closed at shutdown, like the gateway's HTTP client.

Timeouts are short on purpose. Redis normally answers in well under a
millisecond, so a call taking hundreds of milliseconds means something is
wrong. Failing fast lets callers degrade gracefully (the rate limiter fails
open) instead of stalling every request behind a sick Redis.
"""

import logging
from urllib.parse import urlsplit

from redis.asyncio import Redis
from redis.exceptions import RedisError

logger = logging.getLogger(__name__)


def create_redis_client(
    url: str,
    *,
    socket_timeout: float,
    connect_timeout: float,
    max_connections: int,
) -> Redis:
    """Create a pooled client. Connections are opened lazily, on first use."""
    return Redis.from_url(
        url,
        socket_timeout=socket_timeout,
        socket_connect_timeout=connect_timeout,
        max_connections=max_connections,
        health_check_interval=30,  # PING idle connections before reuse
        decode_responses=False,
    )


def describe_redis_url(url: str) -> str:
    """Host, port and db only: the URL may embed a password, which must never be logged."""
    parts = urlsplit(url)
    return f"{parts.scheme}://{parts.hostname}:{parts.port or 6379}{parts.path or '/0'}"


async def redis_is_available(client: Redis) -> bool:
    try:
        return bool(await client.ping())
    except (RedisError, OSError):
        return False
