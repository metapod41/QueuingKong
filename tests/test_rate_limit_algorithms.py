"""The three algorithms, against fakeredis and (when reachable) a real Redis.

Run against real Redis by starting one, e.g.
    docker run -d -p 127.0.0.1:6379:6379 redis:7.4-alpine
Tests use database 15 (override with QK_TEST_REDIS_URL) and unique key names,
so they never touch other data. Without a server, the real-Redis cases skip.
"""

import asyncio
import os
import socket
import uuid
from urllib.parse import urlsplit

import fakeredis
import pytest
from redis.asyncio import Redis

from gateway.rate_limiting.algorithms import (
    FixedWindowLimiter,
    RateLimiter,
    SlidingWindowLimiter,
    TokenBucketLimiter,
)
from gateway.rate_limiting.rates import Rate

REAL_REDIS_URL = os.environ.get("QK_TEST_REDIS_URL", "redis://127.0.0.1:6379/15")


def _real_redis_reachable() -> bool:
    parts = urlsplit(REAL_REDIS_URL)
    try:
        with socket.create_connection((parts.hostname, parts.port or 6379), timeout=0.3):
            return True
    except OSError:
        return False


REAL_REDIS = _real_redis_reachable()


@pytest.fixture(params=["fake", pytest.param("real", marks=pytest.mark.redis)])
async def redis(request):
    if request.param == "fake":
        client = fakeredis.FakeAsyncRedis(server=fakeredis.FakeServer())
        yield client
        await client.aclose()
        return
    if not REAL_REDIS:
        pytest.skip(f"no Redis at {REAL_REDIS_URL}")
    client = Redis.from_url(REAL_REDIS_URL)
    yield client
    await client.aclose()


@pytest.fixture
async def key(redis):
    """A unique key, deleted afterwards (torn down before the redis fixture)."""
    name = f"qk:test:{uuid.uuid4().hex}"
    yield name
    await redis.delete(name, f"{name}:other")


class Clock:
    """Controllable time in seconds."""

    def __init__(self, start: float = 1_000_000.0) -> None:
        self.now = start

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


ALL = [FixedWindowLimiter, SlidingWindowLimiter, TokenBucketLimiter]


async def hits(limiter: RateLimiter, key: str, rate: Rate, n: int) -> list[bool]:
    return [(await limiter.hit(key, rate)).allowed for _ in range(n)]


# --- Behaviour shared by every algorithm -------------------------------------------------


@pytest.mark.parametrize("limiter_cls", ALL)
async def test_allows_up_to_the_limit_then_denies(redis, key, limiter_cls) -> None:
    limiter = limiter_cls(redis, Clock())
    rate = Rate(5, 60)

    results = [await limiter.hit(key, rate) for _ in range(6)]

    assert [r.allowed for r in results] == [True] * 5 + [False]
    assert [r.remaining for r in results[:5]] == [4, 3, 2, 1, 0]
    denied = results[-1]
    assert denied.remaining == 0
    assert denied.retry_after > 0
    assert all(r.limit == 5 for r in results)


@pytest.mark.parametrize("limiter_cls", ALL)
async def test_keys_are_independent(redis, key, limiter_cls) -> None:
    limiter = limiter_cls(redis, Clock())
    rate = Rate(2, 60)
    other = f"{key}:other"
    assert await hits(limiter, key, rate, 3) == [True, True, False]
    assert await hits(limiter, other, rate, 2) == [True, True]


@pytest.mark.parametrize("limiter_cls", ALL)
async def test_every_key_gets_an_expiry(redis, key, limiter_cls) -> None:
    """No algorithm may leave immortal keys behind: Redis memory must stay bounded."""
    await limiter_cls(redis, Clock()).hit(key, Rate(5, 60))
    ttl = await redis.pttl(key)
    assert 0 < ttl <= 61_000


@pytest.mark.parametrize("limiter_cls", ALL)
async def test_concurrent_hits_never_exceed_the_limit(redis, key, limiter_cls) -> None:
    """50 simultaneous requests, limit 10: atomic scripts admit exactly 10."""
    limiter = limiter_cls(redis, Clock())
    results = await asyncio.gather(*(limiter.hit(key, Rate(10, 60)) for _ in range(50)))
    assert sum(r.allowed for r in results) == 10


@pytest.mark.parametrize("limiter_cls", ALL)
async def test_limit_is_shared_by_gateway_instances(redis, key, limiter_cls, request) -> None:
    """Two limiter objects with *separate* connections but the same Redis share one budget."""
    if isinstance(redis, fakeredis.FakeAsyncRedis):
        second = fakeredis.FakeAsyncRedis(server=redis.connection_pool.connection_kwargs["server"])
    else:
        second = Redis.from_url(REAL_REDIS_URL)
    clock = Clock()
    instance_a, instance_b = limiter_cls(redis, clock), limiter_cls(second, clock)
    rate = Rate(4, 60)
    try:
        allowed = [await (instance_a if i % 2 else instance_b).hit(key, rate) for i in range(6)]
        assert [r.allowed for r in allowed] == [True] * 4 + [False] * 2
    finally:
        await second.aclose()


@pytest.mark.parametrize("limiter_cls", ALL)
async def test_cost_greater_than_one(redis, key, limiter_cls) -> None:
    limiter = limiter_cls(redis, Clock())
    rate = Rate(10, 60)
    assert (await limiter.hit(key, rate, cost=7)).allowed
    assert not (await limiter.hit(key, rate, cost=4)).allowed  # 7 + 4 > 10
    assert (await limiter.hit(key, rate, cost=3)).allowed  # a denied request did not consume anything


# --- Fixed window -----------------------------------------------------------------------------


async def test_fixed_window_resets_after_the_window(redis, key) -> None:
    limiter = FixedWindowLimiter(redis)
    rate = Rate(3, 1)
    assert await hits(limiter, key, rate, 4) == [True, True, True, False]

    await asyncio.sleep(1.05)

    assert await hits(limiter, key, rate, 3) == [True, True, True]


async def test_fixed_window_allows_a_burst_across_the_boundary(redis, key) -> None:
    """The algorithm's known weakness: 2x the limit within ~1 window."""
    limiter = FixedWindowLimiter(redis)
    rate = Rate(5, 1)
    first = await hits(limiter, key, rate, 5)
    await asyncio.sleep(1.02)
    second = await hits(limiter, key, rate, 5)
    assert all(first) and all(second)  # 10 requests in ~1 second for a 5/second limit


async def test_fixed_window_heals_a_key_without_ttl(redis, key) -> None:
    await redis.set(key, 99)  # e.g. left behind by a buggy deploy, no expiry
    result = await FixedWindowLimiter(redis).hit(key, Rate(5, 60))
    assert not result.allowed
    assert 0 < await redis.pttl(key) <= 60_000


# --- Sliding window -------------------------------------------------------------------------


async def test_sliding_window_is_exact_over_a_rolling_window(redis, key) -> None:
    clock = Clock()
    limiter = SlidingWindowLimiter(redis, clock)
    rate = Rate(3, 1)

    for _ in range(3):  # t = 0, 0.1, 0.2
        assert (await limiter.hit(key, rate)).allowed
        clock.advance(0.1)

    clock.now += 0.5  # t = 0.8: all three still inside the last second
    denied = await limiter.hit(key, rate)
    assert not denied.allowed
    assert denied.retry_after == pytest.approx(0.2, abs=0.002)  # first entry leaves at t = 1.0

    clock.now += 0.21  # t = 1.01: exactly one slot has freed up
    assert await hits(limiter, key, rate, 2) == [True, False]


async def test_sliding_window_prevents_the_boundary_burst(redis, key) -> None:
    clock = Clock()
    limiter = SlidingWindowLimiter(redis, clock)
    rate = Rate(5, 1)
    clock.advance(0.9)
    assert all(await hits(limiter, key, rate, 5))
    clock.advance(0.2)  # a fixed window would have reset here
    assert not any(await hits(limiter, key, rate, 5))


async def test_same_millisecond_requests_are_all_counted(redis, key) -> None:
    """Unique sorted-set members: identical timestamps must not overwrite each other."""
    limiter = SlidingWindowLimiter(redis, Clock())  # the clock never moves
    assert await hits(limiter, key, Rate(3, 60), 4) == [True, True, True, False]
    assert await redis.zcard(key) == 3


# --- Token bucket ----------------------------------------------------------------------------


async def test_token_bucket_bursts_then_refills_smoothly(redis, key) -> None:
    clock = Clock()
    limiter = TokenBucketLimiter(redis, clock)
    rate = Rate(10, 10)  # capacity 10, refills 1 token per second

    assert all(await hits(limiter, key, rate, 10))  # full burst allowed
    denied = await limiter.hit(key, rate)
    assert not denied.allowed
    assert denied.retry_after == pytest.approx(1.0, abs=0.002)

    clock.advance(0.5)
    assert not (await limiter.hit(key, rate)).allowed
    clock.advance(0.5)
    assert (await limiter.hit(key, rate)).allowed  # exactly one new token
    assert not (await limiter.hit(key, rate)).allowed


async def test_token_bucket_never_exceeds_capacity(redis, key) -> None:
    clock = Clock()
    limiter = TokenBucketLimiter(redis, clock)
    rate = Rate(5, 5)
    await limiter.hit(key, rate)
    clock.advance(3600)  # an hour idle
    assert await hits(limiter, key, rate, 6) == [True] * 5 + [False]


async def test_token_bucket_ignores_a_clock_going_backwards(redis, key) -> None:
    clock = Clock()
    limiter = TokenBucketLimiter(redis, clock)
    rate = Rate(2, 2)
    assert await hits(limiter, key, rate, 3) == [True, True, False]
    clock.advance(-30)  # e.g. another gateway instance with a lagging clock
    assert not (await limiter.hit(key, rate)).allowed
    clock.advance(30)  # back to the original time: still no free tokens
    assert not (await limiter.hit(key, rate)).allowed


async def test_reset_after_reports_time_until_full(redis, key) -> None:
    clock = Clock()
    limiter = TokenBucketLimiter(redis, clock)
    result = None
    for _ in range(4):
        result = await limiter.hit(key, Rate(4, 8))  # 0.5 tokens per second
    assert result.remaining == 0
    assert result.reset_after == pytest.approx(8.0, abs=0.01)


# --- Redis server time --------------------------------------------------------------------


@pytest.mark.parametrize("limiter_cls", [SlidingWindowLimiter, TokenBucketLimiter])
async def test_without_injected_clock_redis_time_is_used(redis, key, limiter_cls) -> None:
    limiter = limiter_cls(redis)  # no clock: the script calls TIME
    assert await hits(limiter, key, Rate(2, 60), 3) == [True, True, False]
