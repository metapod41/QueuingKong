"""Detects blocking code by measuring event-loop lag.

Everything in the gateway shares one event loop per process. A single
blocking call (``time.sleep``, a synchronous HTTP or database client, a CPU
heavy loop, a large synchronous file read) stops *every* request for its whole
duration. Code review catches some of these; measurement catches the rest.

The monitor sleeps for ``interval`` seconds in a loop and measures how late it
wakes up. On an idle, healthy loop the lag is a fraction of a millisecond.
A lag of 300 ms means something held the loop for about 300 ms, and every
in-flight request was delayed by that much. Lags above ``warn_ms`` are logged
(at most every 10 s) and the recent distribution is available to the admin
runtime endpoint (and to Prometheus metrics in Brick 17).
"""

import asyncio
import contextlib
import logging
import time
from collections import deque

logger = logging.getLogger(__name__)


class LoopLagMonitor:
    def __init__(self, *, interval: float = 0.25, warn_ms: float = 100.0, window: int = 240) -> None:
        self._interval = interval
        self._warn = warn_ms / 1000
        self._lags: deque[float] = deque(maxlen=window)  # ~1 minute at 0.25 s
        self._task: asyncio.Task[None] | None = None
        self._last_warning = 0.0
        self.max_lag = 0.0
        self.blocked_events = 0

    async def _run(self) -> None:
        while True:
            started = time.perf_counter()
            await asyncio.sleep(self._interval)
            lag = max(0.0, time.perf_counter() - started - self._interval)
            self._lags.append(lag)
            self.max_lag = max(self.max_lag, lag)
            if lag >= self._warn:
                self.blocked_events += 1
                now = time.monotonic()
                if now - self._last_warning >= 10:
                    self._last_warning = now
                    logger.warning("Event loop was blocked for about %.0f ms; look for blocking calls", lag * 1000)

    def start(self) -> None:
        self._task = asyncio.create_task(self._run(), name="loop-lag-monitor")

    async def stop(self) -> None:
        if self._task is not None:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
            self._task = None

    def snapshot(self) -> dict:
        lags = sorted(self._lags)

        def pct(p: float) -> float:
            return round(lags[min(len(lags) - 1, int(p * len(lags)))] * 1000, 2) if lags else 0.0

        return {
            "samples": len(lags),
            "current_ms": round(self._lags[-1] * 1000, 2) if self._lags else 0.0,
            "p50_ms": pct(0.50),
            "p99_ms": pct(0.99),
            "max_ms": round(self.max_lag * 1000, 2),
            "blocked_events": self.blocked_events,
            "warn_threshold_ms": self._warn * 1000,
        }
