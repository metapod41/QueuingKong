"""The circuit breaker state machine, driven by a fake clock."""

import pytest

from gateway.resilience.circuit_breaker import BreakerSettings, CircuitBreaker, CircuitOpenError, CircuitState


class Clock:
    def __init__(self) -> None:
        self.now = 100.0

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


def breaker(clock: Clock | None = None, **overrides) -> CircuitBreaker:
    settings = BreakerSettings(**({"failure_threshold": 3, "minimum_calls": 10, "window_size": 20,
                                    "recovery_timeout": 10, "max_recovery_timeout": 40,
                                    "success_threshold": 2} | overrides))
    return CircuitBreaker("svc", settings, clock or Clock())


def fail(cb: CircuitBreaker, times: int = 1) -> None:
    for _ in range(times):
        cb.acquire().failure()


def succeed(cb: CircuitBreaker, times: int = 1) -> None:
    for _ in range(times):
        cb.acquire().success()


def test_starts_closed_and_allows_calls() -> None:
    cb = breaker()
    succeed(cb, 50)
    assert cb.state is CircuitState.CLOSED


def test_consecutive_failures_trip_it() -> None:
    cb = breaker()
    fail(cb, 2)
    assert cb.state is CircuitState.CLOSED
    fail(cb)
    assert cb.state is CircuitState.OPEN


def test_a_success_resets_the_streak() -> None:
    cb = breaker(failure_rate_threshold=1.0)  # streak only: this pattern is a 66% failure rate
    for _ in range(5):
        fail(cb, 2)
        succeed(cb)
    assert cb.state is CircuitState.CLOSED


def test_failure_rate_trips_it_even_without_a_streak() -> None:
    cb = breaker(failure_threshold=100, failure_rate_threshold=0.5, minimum_calls=10)
    for _ in range(5):  # alternating: never 2 failures in a row, but 50% fail
        fail(cb)
        succeed(cb)
    assert cb.state is CircuitState.OPEN


def test_rate_needs_minimum_calls() -> None:
    cb = breaker(failure_threshold=100, failure_rate_threshold=0.5, minimum_calls=10)
    fail(cb), succeed(cb), fail(cb), succeed(cb)  # 50%, but only 4 calls
    assert cb.state is CircuitState.CLOSED


def test_open_rejects_immediately_with_retry_after() -> None:
    clock = Clock()
    cb = breaker(clock)
    fail(cb, 3)
    clock.advance(4)
    with pytest.raises(CircuitOpenError) as exc:
        cb.acquire()
    assert exc.value.retry_after == pytest.approx(6)


def test_recovery_timeout_leads_to_half_open_with_limited_probes() -> None:
    clock = Clock()
    cb = breaker(clock, half_open_max_calls=1)
    fail(cb, 3)
    clock.advance(10)

    probe = cb.acquire()
    assert cb.state is CircuitState.HALF_OPEN
    with pytest.raises(CircuitOpenError):  # only one probe at a time
        cb.acquire()
    probe.success()
    second = cb.acquire()  # the probe slot is free again
    second.success()
    assert cb.state is CircuitState.CLOSED  # success_threshold = 2


def test_failed_probe_reopens_with_doubled_timeout() -> None:
    clock = Clock()
    cb = breaker(clock)
    fail(cb, 3)
    clock.advance(10)
    cb.acquire().failure()
    assert cb.state is CircuitState.OPEN
    assert cb.retry_after() == pytest.approx(20)

    clock.advance(20)
    cb.acquire().failure()
    assert cb.retry_after() == pytest.approx(40)
    clock.advance(40)
    cb.acquire().failure()
    assert cb.retry_after() == pytest.approx(40)  # capped at max_recovery_timeout


def test_closing_resets_the_backoff() -> None:
    clock = Clock()
    cb = breaker(clock)
    fail(cb, 3)
    clock.advance(10)
    cb.acquire().failure()  # timeout now 20
    clock.advance(20)
    succeed(cb, 2)
    assert cb.state is CircuitState.CLOSED
    fail(cb, 3)
    assert cb.retry_after() == pytest.approx(10)


def test_late_outcomes_from_an_earlier_state_are_ignored() -> None:
    """A slow call admitted while CLOSED must not close an OPEN breaker by succeeding late."""
    clock = Clock()
    cb = breaker(clock)
    slow = cb.acquire()
    fail(cb, 3)
    assert cb.state is CircuitState.OPEN
    slow.success()
    assert cb.state is CircuitState.OPEN


def test_ignored_outcomes_free_probe_slots_without_counting() -> None:
    clock = Clock()
    cb = breaker(clock)
    fail(cb, 3)
    clock.advance(10)
    cb.acquire().ignore()  # e.g. the client disconnected
    assert cb.state is CircuitState.HALF_OPEN
    cb.acquire().success()  # the slot was released
    cb.acquire().success()
    assert cb.state is CircuitState.CLOSED


def test_permit_reports_only_once() -> None:
    cb = breaker()
    permit = cb.acquire()
    permit.failure()
    permit.failure()
    permit.success()
    assert cb.snapshot()["consecutive_failures"] == 1


def test_reset_and_snapshot() -> None:
    cb = breaker()
    fail(cb, 3)
    snap = cb.snapshot()
    assert snap["state"] == "open" and snap["times_opened"] == 1 and snap["window_calls"] == 3
    cb.reset()
    assert cb.state is CircuitState.CLOSED
    assert cb.snapshot()["window_calls"] == 0


def test_rate_is_checked_when_the_window_fills_on_a_success() -> None:
    cb = breaker(failure_threshold=100, failure_rate_threshold=0.5, minimum_calls=10)
    for _ in range(5):
        fail(cb)
        if cb.state is CircuitState.OPEN:
            break
        succeed(cb)
    # 9 calls at 5/9 failures: below minimum_calls; the 10th call (a success) brings 5/10 = 50%.
    assert cb.state is CircuitState.OPEN
