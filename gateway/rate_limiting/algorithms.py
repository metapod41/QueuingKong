"""Rate-limiting algorithms as atomic Redis Lua scripts.

Why Lua: a limiter has to read the current state, decide, and write the new
state. Done as separate commands from Python, two gateway instances can both
read "9 of 10 used", both allow, and let 11 requests through. Redis runs a Lua
script as a single atomic step (nothing else executes meanwhile), so the
decision is consistent across every gateway instance sharing the Redis.

Time: by default the scripts read the clock with Redis's own ``TIME``
command, so every gateway instance agrees on "now" even if the machines'
clocks drift. Tests can inject a clock, whose value is passed in instead.

Every script returns ``{allowed, remaining, reset_ms, retry_ms}`` as integers:
Redis truncates Lua numbers to integers in replies, so fractional state (the
token bucket's token count) is stored in Redis as a string and never returned raw.

| Algorithm      | Redis type  | Memory per client | Accuracy                                          |
|----------------|-------------|-------------------|---------------------------------------------------|
| Fixed window   | string      | O(1)              | Allows up to 2x the limit across a window boundary |
| Sliding window | sorted set  | O(limit)          | Exact: at most ``limit`` in any rolling window     |
| Token bucket   | hash        | O(1)              | Smooth refill; allows bursts up to ``limit``       |
"""

import math
import uuid
from abc import ABC, abstractmethod
from collections.abc import Callable
from dataclasses import dataclass
from typing import ClassVar

from redis.asyncio import Redis

from gateway.rate_limiting.rates import Rate

# Shared prelude: the injected time if given, otherwise Redis server time in ms.
_NOW = """
local function now_ms(arg)
  if arg and arg ~= '' then return tonumber(arg) end
  local t = redis.call('TIME')
  return tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
end
"""

# KEYS[1] counter | ARGV: limit, window_ms, cost
# The window starts with the first request and lasts window_ms (the key's TTL).
FIXED_WINDOW_LUA = """
local limit = tonumber(ARGV[1])
local window = tonumber(ARGV[2])
local cost = tonumber(ARGV[3])

local current = tonumber(redis.call('GET', KEYS[1]) or '0')
local ttl = redis.call('PTTL', KEYS[1])

if current + cost > limit then
  if ttl < 0 then
    -- Self-heal a counter that somehow lost its TTL, or it would block forever.
    redis.call('PEXPIRE', KEYS[1], window)
    ttl = window
  end
  return {0, math.max(limit - current, 0), ttl, ttl}
end

local count = redis.call('INCRBY', KEYS[1], cost)
if ttl < 0 then
  redis.call('PEXPIRE', KEYS[1], window)
  ttl = window
end
return {1, limit - count, ttl, 0}
"""

# KEYS[1] sorted set of request timestamps | ARGV: limit, window_ms, cost, member, now_ms?
SLIDING_WINDOW_LUA = _NOW + """
local limit = tonumber(ARGV[1])
local window = tonumber(ARGV[2])
local cost = tonumber(ARGV[3])
local member = ARGV[4]
local now = now_ms(ARGV[5])

-- Forget requests that have left the rolling window.
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now - window)
local count = redis.call('ZCARD', KEYS[1])

if count + cost > limit then
  -- The request fits once enough of the oldest entries have expired.
  local index = count + cost - limit - 1
  local entry = redis.call('ZRANGE', KEYS[1], index, index, 'WITHSCORES')
  local retry = window
  if entry[2] then retry = tonumber(entry[2]) + window - now end
  local newest = redis.call('ZRANGE', KEYS[1], -1, -1, 'WITHSCORES')
  local reset = window
  if newest[2] then reset = tonumber(newest[2]) + window - now end
  return {0, math.max(limit - count, 0), reset, retry}
end

for i = 1, cost do
  redis.call('ZADD', KEYS[1], now, member .. ':' .. i)
end
redis.call('PEXPIRE', KEYS[1], window)
return {1, limit - count - cost, window, 0}
"""

# KEYS[1] hash {tokens, ts} | ARGV: capacity, period_ms, cost, now_ms?
# Refills continuously at capacity/period tokens per ms, up to capacity.
TOKEN_BUCKET_LUA = _NOW + """
local capacity = tonumber(ARGV[1])
local period = tonumber(ARGV[2])
local cost = tonumber(ARGV[3])
local now = now_ms(ARGV[4])
local rate = capacity / period

local state = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens = tonumber(state[1])
local ts = tonumber(state[2])
if tokens == nil or ts == nil then
  tokens = capacity
  ts = now
end

-- A clock that steps backwards must not mint extra tokens later.
local elapsed = math.max(0, now - ts)
tokens = math.min(capacity, tokens + elapsed * rate)

local allowed = 0
local retry = 0
if tokens >= cost then
  tokens = tokens - cost
  allowed = 1
else
  retry = math.ceil((cost - tokens) / rate)
end

redis.call('HSET', KEYS[1], 'tokens', tostring(tokens), 'ts', tostring(math.max(now, ts)))
local reset = math.ceil((capacity - tokens) / rate)
-- Once the bucket would be full again the key is redundant: let it expire.
redis.call('PEXPIRE', KEYS[1], reset + 1000)
return {allowed, math.floor(tokens), reset, retry}
"""


@dataclass(frozen=True, slots=True)
class RateLimitResult:
    allowed: bool
    limit: int
    remaining: int
    reset_after: float  # seconds until the quota is fully restored
    retry_after: float  # seconds until the next request would be allowed (0 if allowed)


class RateLimiter(ABC):
    algorithm: ClassVar[str]
    script_source: ClassVar[str]

    def __init__(self, redis: Redis, clock: Callable[[], float] | None = None) -> None:
        # register_script sends EVALSHA (just the script's hash) and falls back
        # to EVAL with the full source only if Redis has not cached it yet.
        self._script = redis.register_script(self.script_source)
        self._clock = clock

    def _now_arg(self) -> str:
        return "" if self._clock is None else str(int(self._clock() * 1000))

    @abstractmethod
    def _args(self, rate: Rate, cost: int) -> list[str | int]: ...

    async def hit(self, key: str, rate: Rate, cost: int = 1) -> RateLimitResult:
        """Count one request (of weight ``cost``) against ``key`` and decide."""
        allowed, remaining, reset_ms, retry_ms = await self._script(keys=[key], args=self._args(rate, cost))
        return RateLimitResult(
            allowed=bool(allowed),
            limit=rate.limit,
            remaining=max(int(remaining), 0),
            reset_after=max(int(reset_ms), 0) / 1000,
            retry_after=max(int(retry_ms), 0) / 1000,
        )


class FixedWindowLimiter(RateLimiter):
    algorithm = "fixed_window"
    script_source = FIXED_WINDOW_LUA

    def _args(self, rate: Rate, cost: int) -> list[str | int]:
        return [rate.limit, rate.period_ms, cost]


class SlidingWindowLimiter(RateLimiter):
    algorithm = "sliding_window"
    script_source = SLIDING_WINDOW_LUA

    def _args(self, rate: Rate, cost: int) -> list[str | int]:
        # A unique member per request: two requests in the same millisecond
        # would otherwise overwrite each other in the sorted set.
        return [rate.limit, rate.period_ms, cost, uuid.uuid4().hex, self._now_arg()]


class TokenBucketLimiter(RateLimiter):
    algorithm = "token_bucket"
    script_source = TOKEN_BUCKET_LUA

    def _args(self, rate: Rate, cost: int) -> list[str | int]:
        return [rate.limit, rate.period_ms, cost, self._now_arg()]


LIMITERS: dict[str, type[RateLimiter]] = {
    cls.algorithm: cls for cls in (FixedWindowLimiter, SlidingWindowLimiter, TokenBucketLimiter)
}


def create_limiter(algorithm: str, redis: Redis, clock: Callable[[], float] | None = None) -> RateLimiter:
    return LIMITERS[algorithm](redis, clock)


def seconds_ceil(value: float) -> int:
    """Whole seconds for headers, never rounding a positive wait down to 0."""
    return math.ceil(value) if value > 0 else 0
