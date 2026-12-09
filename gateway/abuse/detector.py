"""Strike-based blocking of abusive clients.

Rate limiting answers "too fast right now". Abuse detection answers "this
client keeps misbehaving": a subject (an IP, a user or an API key) collects a
*strike* each time it

* is rate limited (429) on its own budget, or
* presents invalid credentials (401): guessing tokens or keys.

``threshold`` strikes within ``window`` seconds block the subject for
``block`` seconds. While blocked, every request gets 429 with a Retry-After
equal to the remaining block time, *before* authentication and rate limiting
run, so a blocked client costs almost nothing.

Per-account login limits are deliberately not strikes: an attacker failing
logins against a victim's account would otherwise get the *victim* blocked.

Recording a strike is one atomic Lua script (count, check, block, reset).
Both keys of a subject share a hash tag, so the script is cluster-safe. Like
the rate limiter, the detector fails open when Redis is unavailable.
"""

import logging
import time

from fastapi import FastAPI, Request, status
from fastapi.responses import JSONResponse
from redis.asyncio import Redis
from redis.exceptions import RedisError

from core.errors import error_response
from gateway.rate_limiting.algorithms import seconds_ceil
from gateway.resilience.redis_guard import UNGUARDED, RedisGuard

logger = logging.getLogger(__name__)

# KEYS[1] strikes counter, KEYS[2] block flag | ARGV: threshold, window_ms, block_ms
# Returns the remaining block in ms (0 if not blocked).
STRIKE_LUA = """
local blocked = redis.call('PTTL', KEYS[2])
if blocked > 0 then return blocked end
local strikes = redis.call('INCR', KEYS[1])
if strikes == 1 then redis.call('PEXPIRE', KEYS[1], ARGV[2]) end
if strikes >= tonumber(ARGV[1]) then
  redis.call('SET', KEYS[2], '1', 'PX', ARGV[3])
  redis.call('DEL', KEYS[1])
  return tonumber(ARGV[3])
end
return 0
"""


class ClientBlocked(Exception):
    def __init__(self, subject: str, retry_after: float) -> None:
        super().__init__(f"{subject} is blocked")
        self.subject = subject
        self.retry_after = retry_after


class AbuseDetector:
    def __init__(
        self,
        redis: Redis,
        *,
        prefix: str,
        threshold: int,
        window_seconds: int,
        block_seconds: int,
        enabled: bool = True,
        guard: RedisGuard = UNGUARDED,
    ) -> None:
        self._redis = redis
        self._guard = guard
        self._prefix = prefix
        self._script = redis.register_script(STRIKE_LUA)
        self.threshold = threshold
        self.window_ms = window_seconds * 1000
        self.block_ms = block_seconds * 1000
        self.enabled = enabled
        self._last_failure_log = 0.0

    def _keys(self, subject: str) -> tuple[str, str]:
        return f"{self._prefix}:{{{subject}}}:strikes", f"{self._prefix}:{{{subject}}}:block"

    def _warn(self, exc: Exception) -> None:
        now = time.monotonic()
        if now - self._last_failure_log >= 30:
            self._last_failure_log = now
            logger.warning("Abuse detection unavailable (%s); not blocking", type(exc).__name__)

    async def record_strike(self, subject: str, reason: str) -> float:
        """Count one violation. Returns the block duration in seconds if this strike blocked the subject."""
        if not self.enabled:
            return 0.0
        try:
            blocked_ms = int(
                await self._guard.call(
                    lambda: self._script(keys=list(self._keys(subject)), args=[self.threshold, self.window_ms, self.block_ms])
                )
            )
        except (RedisError, OSError) as exc:
            self._warn(exc)
            return 0.0
        if blocked_ms == self.block_ms:
            logger.warning("Blocked %s for %ds after %d strikes (last: %s)", subject, self.block_ms // 1000,
                           self.threshold, reason)
        return blocked_ms / 1000

    async def ensure_allowed(self, *subjects: str) -> None:
        """Raise ``ClientBlocked`` if any subject is currently blocked."""
        if not self.enabled or not subjects:
            return
        async def read_blocks() -> list:
            async with self._redis.pipeline(transaction=False) as pipe:
                for subject in subjects:
                    pipe.pttl(self._keys(subject)[1])
                return await pipe.execute()

        try:
            remaining = await self._guard.call(read_blocks)
        except (RedisError, OSError) as exc:
            self._warn(exc)
            return
        for subject, ttl_ms in zip(subjects, remaining, strict=True):
            if ttl_ms and ttl_ms > 0:
                raise ClientBlocked(subject, ttl_ms / 1000)

    async def list_blocked(self) -> list[dict]:
        rows = []
        async for key in self._redis.scan_iter(match=f"{self._prefix}:*:block", count=200):
            name = key.decode() if isinstance(key, bytes) else key
            subject = name[len(self._prefix) + 2 : -len("}:block")]
            ttl_ms = await self._redis.pttl(name)
            if ttl_ms > 0:
                rows.append({"subject": subject, "remaining_seconds": seconds_ceil(ttl_ms / 1000)})
        return sorted(rows, key=lambda row: row["subject"])

    async def unblock(self, subject: str) -> bool:
        return bool(await self._redis.delete(*self._keys(subject)))


async def client_blocked_handler(request: Request, exc: ClientBlocked) -> JSONResponse:
    wait = max(seconds_ceil(exc.retry_after), 1)
    return error_response(
        status.HTTP_429_TOO_MANY_REQUESTS,
        f"Temporarily blocked after repeated violations. Try again in {wait} seconds.",
        headers={"Retry-After": str(wait)},
    )


def register_abuse_handlers(app: FastAPI) -> None:
    app.add_exception_handler(ClientBlocked, client_blocked_handler)
