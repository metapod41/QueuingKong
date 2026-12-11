"""Request coalescing ("single flight") for cache misses.

When a popular cached response expires, every concurrent request for it
misses at the same moment and all of them go upstream: a cache stampede, a
burst of N identical requests hitting a service exactly when its cache stopped
protecting it.

With coalescing, the first request to miss becomes the *leader* and fetches
from upstream (and fills the cache, as before). Concurrent requests for the
same cache slot become *followers*: they wait for the leader to finish, then
read the fresh entry from the cache. N misses become 1 upstream request.

Robustness rules:

* Followers wait at most ``max_wait`` seconds (and never past their own
  deadline). If the leader produced nothing cacheable (an error, a
  ``no-store`` response), followers simply make their own upstream request:
  coalescing is an optimisation, never a reason to fail.
* A flight older than ``max_age`` is treated as dead (its leader crashed
  without signalling), and the next request takes over as leader. A stuck
  entry can't make every future request wait.
* Coalescing is per gateway process. With several gateways a stampede is
  reduced from N to one request per gateway, which is usually enough;
  fleet-wide coalescing would need a distributed lock.

Everything here is synchronous except waiting, so the leader election
(check and insert) is atomic on the event loop.
"""

import asyncio
import time
from collections.abc import Callable
from dataclasses import dataclass, field


@dataclass
class Flight:
    started: float
    done: asyncio.Event = field(default_factory=asyncio.Event)


class SingleFlight:
    def __init__(self, *, max_age: float = 30.0, clock: Callable[[], float] = time.monotonic) -> None:
        self._flights: dict[str, Flight] = {}
        self._max_age = max_age
        self._clock = clock
        self.led = 0
        self.coalesced = 0

    def join(self, key: str) -> Flight | None:
        """Return the running flight to wait on, or None if the caller is now the leader."""
        flight = self._flights.get(key)
        if flight is not None and self._clock() - flight.started < self._max_age:
            self.coalesced += 1
            return flight
        self._flights[key] = Flight(started=self._clock())
        self.led += 1
        return None

    def finish(self, key: str) -> None:
        """Called by the leader when done (successfully or not). Idempotent."""
        flight = self._flights.pop(key, None)
        if flight is not None:
            flight.done.set()

    async def wait(self, flight: Flight, timeout: float) -> bool:
        """Wait for a flight; True if it finished within ``timeout``."""
        try:
            async with asyncio.timeout(max(0.0, timeout)):
                await flight.done.wait()
            return True
        except TimeoutError:
            return False

    def snapshot(self) -> dict:
        return {"in_flight": len(self._flights), "led": self.led, "coalesced": self.coalesced}
