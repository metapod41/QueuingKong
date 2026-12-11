"""A semaphore with a bounded, fair wait queue: admission control and load shedding.

Why limit concurrency at all, if asyncio can juggle thousands of requests?
Because each in-flight request still holds memory, an upstream connection,
Redis and database round trips, and a share of the CPU. Past the point where
the gateway or its upstreams saturate, accepting more work only makes
*every* request slower (queues grow, timeouts fire, retries pile on) until
the whole system collapses. Capping in-flight work keeps latency bounded:

* up to ``limit`` requests run concurrently;
* up to ``max_waiting`` more wait, in FIFO order, for at most ``wait_timeout``
  seconds;
* everything beyond that is rejected *immediately* (``Overloaded``, 503),
  which is cheap. That's load shedding.

Why not ``asyncio.Semaphore``? It has no bound on waiters, no wait timeout,
and no statistics, and it binds itself to the first event loop that uses it.
This class keeps plain counters plus one future per waiter, created in
whatever loop is running.

The subtle case: a waiter can time out (or be cancelled) at the very moment a
slot is handed to it. ``release`` hands slots over by resolving the next
waiter's future *without* decrementing ``in_use``. If that waiter is already
leaving, it must pass the slot on, or the slot leaks forever.
"""

import asyncio
import contextlib
from collections import deque
from collections.abc import AsyncIterator


class Overloaded(Exception):
    def __init__(self, name: str, reason: str) -> None:
        super().__init__(f"{name}: {reason}")
        self.name = name
        self.reason = reason


class ConcurrencyLimiter:
    def __init__(self, name: str, limit: int, *, max_waiting: int = 0, wait_timeout: float = 0.0) -> None:
        if limit < 1:
            raise ValueError("limit must be at least 1")
        self.name = name
        self.limit = limit
        self.max_waiting = max_waiting
        self.wait_timeout = wait_timeout
        self._in_use = 0
        self._waiters: deque[asyncio.Future[None]] = deque()
        # Statistics
        self.admitted = 0
        self.rejected = 0
        self.timed_out = 0
        self.peak_in_use = 0
        self.peak_waiting = 0

    @property
    def in_use(self) -> int:
        return self._in_use

    @property
    def waiting(self) -> int:
        return len(self._waiters)

    async def acquire(self) -> None:
        # Fast path: a free slot and nobody queued ahead of us (FIFO fairness).
        if self._in_use < self.limit and not self._waiters:
            self._admit()
            return
        if len(self._waiters) >= self.max_waiting:
            self.rejected += 1
            raise Overloaded(self.name, "too many requests waiting")

        future: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        self._waiters.append(future)
        self.peak_waiting = max(self.peak_waiting, len(self._waiters))
        try:
            async with asyncio.timeout(self.wait_timeout):
                await future  # resolved by release(): the slot is ours
        except BaseException as exc:
            if future.done() and not future.cancelled():
                # A slot was handed to us just as we gave up: pass it on.
                self.release()
            else:
                with contextlib.suppress(ValueError):
                    self._waiters.remove(future)
            if isinstance(exc, TimeoutError):
                self.rejected += 1
                self.timed_out += 1
                raise Overloaded(self.name, "waited too long for a slot") from None
            raise
        self.admitted += 1  # _in_use was carried over from the releaser

    def _admit(self) -> None:
        self._in_use += 1
        self.admitted += 1
        self.peak_in_use = max(self.peak_in_use, self._in_use)

    def release(self) -> None:
        while self._waiters:
            future = self._waiters.popleft()
            if not future.done():
                future.set_result(None)  # hand the slot over; in_use is unchanged
                return
        self._in_use -= 1

    @contextlib.asynccontextmanager
    async def slot(self) -> AsyncIterator[None]:
        await self.acquire()
        try:
            yield
        finally:
            self.release()

    def snapshot(self) -> dict:
        return {
            "name": self.name,
            "limit": self.limit,
            "in_use": self._in_use,
            "waiting": len(self._waiters),
            "max_waiting": self.max_waiting,
            "wait_timeout_seconds": self.wait_timeout,
            "admitted": self.admitted,
            "rejected": self.rejected,
            "timed_out": self.timed_out,
            "peak_in_use": self.peak_in_use,
            "peak_waiting": self.peak_waiting,
        }


async def overloaded_handler(request, exc: Overloaded):  # noqa: ANN001, ANN201
    from fastapi import status

    from core.errors import error_response

    # Cheap and fast on purpose: shedding load must cost almost nothing.
    return error_response(
        status.HTTP_503_SERVICE_UNAVAILABLE, "Gateway is overloaded; retry shortly", headers={"Retry-After": "1"}
    )


def register_concurrency_handlers(app) -> None:  # noqa: ANN001
    app.add_exception_handler(Overloaded, overloaded_handler)
