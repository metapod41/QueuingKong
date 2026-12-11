"""Concurrency primitives: limiter, cancellation, single flight, loop monitor, registry reloads."""

import asyncio
import time

import pytest

from gateway.concurrency.cancellation import ClientDisconnected, race_disconnect
from gateway.concurrency.limiter import ConcurrencyLimiter, Overloaded
from gateway.concurrency.loop_monitor import LoopLagMonitor
from gateway.concurrency.singleflight import SingleFlight
from gateway.routing.models import ServiceRoute
from gateway.routing.registry import ServiceRegistry
from gateway.routing.store import RegistrySynchronizer

# --- ConcurrencyLimiter ------------------------------------------------------------------------


async def test_limits_concurrency_to_the_limit() -> None:
    limiter = ConcurrencyLimiter("t", 3, max_waiting=100, wait_timeout=5)
    running = peak = 0

    async def job() -> None:
        nonlocal running, peak
        async with limiter.slot():
            running += 1
            peak = max(peak, running)
            await asyncio.sleep(0.01)
            running -= 1

    await asyncio.gather(*(job() for _ in range(30)))
    assert peak == 3
    assert limiter.in_use == 0 and limiter.waiting == 0
    assert limiter.admitted == 30 and limiter.peak_in_use == 3


async def test_waiters_are_served_in_arrival_order() -> None:
    limiter = ConcurrencyLimiter("t", 1, max_waiting=10, wait_timeout=5)
    await limiter.acquire()
    order: list[int] = []

    async def job(n: int) -> None:
        async with limiter.slot():
            order.append(n)

    tasks = [asyncio.create_task(job(n)) for n in range(5)]
    await asyncio.sleep(0)  # all queue up
    limiter.release()
    await asyncio.gather(*tasks)
    assert order == [0, 1, 2, 3, 4]


async def test_full_queue_rejects_immediately() -> None:
    limiter = ConcurrencyLimiter("t", 1, max_waiting=1, wait_timeout=5)
    await limiter.acquire()
    waiter = asyncio.create_task(limiter.acquire())
    await asyncio.sleep(0)

    started = time.perf_counter()
    with pytest.raises(Overloaded, match="too many requests waiting"):
        await limiter.acquire()
    assert time.perf_counter() - started < 0.05  # shedding is instant
    assert limiter.rejected == 1
    limiter.release()
    await waiter
    limiter.release()


async def test_no_queue_means_reject_when_busy() -> None:
    limiter = ConcurrencyLimiter("t", 1)
    await limiter.acquire()
    with pytest.raises(Overloaded):
        await limiter.acquire()


async def test_waiting_too_long_is_rejected() -> None:
    limiter = ConcurrencyLimiter("t", 1, max_waiting=5, wait_timeout=0.05)
    await limiter.acquire()
    with pytest.raises(Overloaded, match="waited too long"):
        await limiter.acquire()
    assert limiter.timed_out == 1 and limiter.waiting == 0
    limiter.release()
    assert limiter.in_use == 0


async def test_slot_handed_to_a_waiter_that_is_cancelled_is_passed_on() -> None:
    """The subtle race: release() hands the slot over, and the waiter is cancelled
    before it resumes. The slot must not leak."""
    limiter = ConcurrencyLimiter("t", 1, max_waiting=5, wait_timeout=5)
    await limiter.acquire()
    leaving = asyncio.create_task(limiter.acquire())
    staying = asyncio.create_task(limiter.acquire())
    await asyncio.sleep(0)

    limiter.release()  # hands the slot to `leaving` (its future is now done)...
    leaving.cancel()  # ...which is cancelled before it ever runs
    with pytest.raises(asyncio.CancelledError):
        await leaving
    await asyncio.wait_for(staying, 1)  # the slot was passed on, not lost
    limiter.release()
    assert limiter.in_use == 0


async def test_cancelled_waiter_leaves_the_queue() -> None:
    limiter = ConcurrencyLimiter("t", 1, max_waiting=5, wait_timeout=5)
    await limiter.acquire()
    waiter = asyncio.create_task(limiter.acquire())
    await asyncio.sleep(0)
    waiter.cancel()
    with pytest.raises(asyncio.CancelledError):
        await waiter
    assert limiter.waiting == 0
    limiter.release()
    assert limiter.in_use == 0


# --- race_disconnect -----------------------------------------------------------------------------


def receive_from(disconnect: asyncio.Event):
    async def receive() -> dict:
        await disconnect.wait()
        return {"type": "http.disconnect"}

    return receive


async def test_work_wins_when_the_client_stays() -> None:
    async def work() -> str:
        await asyncio.sleep(0.01)
        return "done"

    assert await race_disconnect(work(), receive_from(asyncio.Event())) == "done"


async def test_disconnect_cancels_the_work() -> None:
    disconnect, cancelled = asyncio.Event(), asyncio.Event()

    async def slow_upstream() -> str:
        try:
            await asyncio.sleep(10)
            return "too late"
        except asyncio.CancelledError:
            cancelled.set()
            raise

    async def client_leaves() -> None:
        await asyncio.sleep(0.02)
        disconnect.set()

    asyncio.create_task(client_leaves())
    started = time.perf_counter()
    with pytest.raises(ClientDisconnected):
        await race_disconnect(slow_upstream(), receive_from(disconnect))
    assert cancelled.is_set()
    assert time.perf_counter() - started < 1


async def test_errors_from_the_work_propagate() -> None:
    async def failing() -> None:
        raise ValueError("boom")

    with pytest.raises(ValueError, match="boom"):
        await race_disconnect(failing(), receive_from(asyncio.Event()))


async def test_outer_cancellation_cancels_both_tasks() -> None:
    cancelled = asyncio.Event()

    async def slow() -> None:
        try:
            await asyncio.sleep(10)
        except asyncio.CancelledError:
            cancelled.set()
            raise

    racer = asyncio.create_task(race_disconnect(slow(), receive_from(asyncio.Event())))
    await asyncio.sleep(0.01)
    racer.cancel()
    with pytest.raises(asyncio.CancelledError):
        await racer
    assert cancelled.is_set()


# --- SingleFlight ------------------------------------------------------------------------------------


async def test_one_leader_many_followers() -> None:
    flights = SingleFlight()
    assert flights.join("k") is None  # leader
    followers = [flights.join("k") for _ in range(5)]
    assert all(f is not None for f in followers)

    waits = [asyncio.create_task(flights.wait(f, 1)) for f in followers]
    await asyncio.sleep(0)
    flights.finish("k")
    assert await asyncio.gather(*waits) == [True] * 5
    assert flights.snapshot() == {"in_flight": 0, "led": 1, "coalesced": 5}
    flights.finish("k")  # idempotent


async def test_follower_gives_up_after_its_timeout() -> None:
    flights = SingleFlight()
    flights.join("k")
    assert await flights.wait(flights.join("k"), 0.02) is False


async def test_a_dead_flight_is_taken_over() -> None:
    now = [0.0]
    flights = SingleFlight(max_age=30, clock=lambda: now[0])
    flights.join("k")  # leader that will never finish
    now[0] = 31
    assert flights.join("k") is None  # the next request leads instead of waiting forever


# --- Loop lag monitor -----------------------------------------------------------------------------------


async def test_blocking_code_is_detected() -> None:
    monitor = LoopLagMonitor(interval=0.02, warn_ms=50)
    monitor.start()
    await asyncio.sleep(0.05)
    time.sleep(0.2)  # deliberately block the event loop
    await asyncio.sleep(0.05)
    await monitor.stop()

    snapshot = monitor.snapshot()
    assert snapshot["blocked_events"] >= 1
    assert snapshot["max_ms"] >= 150


async def test_idle_loop_has_low_lag() -> None:
    monitor = LoopLagMonitor(interval=0.01, warn_ms=50)
    monitor.start()
    await asyncio.sleep(0.15)
    await monitor.stop()
    assert monitor.snapshot()["blocked_events"] == 0


# --- Registry reload ordering ---------------------------------------------------------------------------


class SlowStore:
    """Revision 1 loads slowly, revision 2 quickly: the race that used to apply stale routes."""

    def __init__(self) -> None:
        self.revision_value = 1

    async def load(self):
        revision = self.revision_value
        if revision == 1:
            await asyncio.sleep(0.05)
        name = f"r{revision}"
        return revision, [ServiceRoute(name=name, prefix=f"/{name}", upstream_url="http://x:1")]

    async def revision(self) -> int:
        return self.revision_value


async def test_an_older_snapshot_never_replaces_a_newer_one() -> None:
    store, registry = SlowStore(), ServiceRegistry()
    sync = RegistrySynchronizer(store, registry, interval=60)

    slow_reload = asyncio.create_task(sync.reload())  # starts loading revision 1
    await asyncio.sleep(0.01)
    store.revision_value = 2  # an admin change lands meanwhile
    await sync.reload()  # waits for the lock, then loads revision 2
    await slow_reload

    assert [r.name for r in registry.list()] == ["r2"]
