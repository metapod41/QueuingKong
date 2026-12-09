"""A circuit breaker: stop calling a dependency that keeps failing.

Without one, every request to a failing service still waits for its timeout
or error, which holds connections and coroutines, piles up latency, and keeps
hammering a service that is trying to recover. A breaker notices the failures
and, for a while, fails requests *immediately* instead.

    CLOSED ---(too many failures)---> OPEN ---(recovery timeout)---> HALF_OPEN
      ^                                ^                                |
      |                                +------(a probe fails)-----------+
      +--------------(enough probes succeed)----------------------------+

* CLOSED: requests flow. Outcomes are counted. The breaker trips when either
  ``failure_threshold`` calls fail *in a row*, or at least ``minimum_calls``
  of the last ``window_size`` calls are recorded and the failure *rate*
  reaches ``failure_rate_threshold``. The streak catches a hard outage at
  once; the rate catches a service that fails, say, every other request.
* OPEN: requests are rejected immediately (no network call) until the
  recovery timeout passes. If the service keeps failing, each re-opening
  doubles the timeout (exponential backoff) up to ``max_recovery_timeout``,
  so a long outage is probed less and less often.
* HALF_OPEN: up to ``half_open_max_calls`` trial requests are let through
  at once; everything else is still rejected. ``success_threshold``
  successes close the breaker; a single failure opens it again.

Callers take a ``Permit`` before the call and report exactly one outcome on
it: success, failure, or ``ignore`` (the call says nothing about the
dependency's health, e.g. the client disconnected).

Concurrency: all methods are synchronous and never await, so each state
check-and-update runs atomically on the event loop; no lock is needed. The
half-open probe limit is enforced the same way. (With threads, every method
would need a lock.)
"""

import logging
import time
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass
from enum import StrEnum

logger = logging.getLogger(__name__)


class CircuitState(StrEnum):
    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"


@dataclass(frozen=True, slots=True)
class BreakerSettings:
    failure_threshold: int = 5
    failure_rate_threshold: float = 0.5
    window_size: int = 20
    minimum_calls: int = 10
    recovery_timeout: float = 10.0
    max_recovery_timeout: float = 120.0
    half_open_max_calls: int = 1
    success_threshold: int = 2


class CircuitOpenError(Exception):
    def __init__(self, name: str, retry_after: float) -> None:
        super().__init__(f"circuit '{name}' is open")
        self.name = name
        self.retry_after = retry_after


class Permit:
    """One call admitted by the breaker. Report its outcome exactly once."""

    __slots__ = ("_breaker", "_generation", "_probe", "_done")

    def __init__(self, breaker: "CircuitBreaker", generation: int, probe: bool) -> None:
        self._breaker = breaker
        self._generation = generation
        self._probe = probe
        self._done = False

    def success(self) -> None:
        self._finish(True)

    def failure(self) -> None:
        self._finish(False)

    def ignore(self) -> None:
        self._finish(None)

    def _finish(self, ok: bool | None) -> None:
        if self._done:
            return
        self._done = True
        self._breaker._record(self._generation, self._probe, ok)


class CircuitBreaker:
    def __init__(
        self, name: str, settings: BreakerSettings, clock: Callable[[], float] = time.monotonic
    ) -> None:
        self.name = name
        self.settings = settings
        self._clock = clock
        self.state = CircuitState.CLOSED
        # Calls admitted under an old state must not count in the new one: a
        # slow request started while CLOSED finishing after the breaker opened
        # says nothing about the service *now*. Each transition bumps this.
        self._generation = 0
        self._streak = 0
        self._window: deque[bool] = deque(maxlen=settings.window_size)
        self._opened_at = 0.0
        self._recovery_timeout = settings.recovery_timeout
        self._probes_in_flight = 0
        self._probe_successes = 0
        self.times_opened = 0

    # --- Admission --------------------------------------------------------------

    def retry_after(self) -> float:
        if self.state is not CircuitState.OPEN:
            return 0.0
        return max(0.0, self._opened_at + self._recovery_timeout - self._clock())

    def acquire(self) -> Permit:
        """Admit one call or raise ``CircuitOpenError``."""
        if self.state is CircuitState.OPEN:
            if self._clock() - self._opened_at < self._recovery_timeout:
                raise CircuitOpenError(self.name, self.retry_after())
            self._transition(CircuitState.HALF_OPEN)

        if self.state is CircuitState.HALF_OPEN:
            if self._probes_in_flight >= self.settings.half_open_max_calls:
                # Probes are already testing the waters; don't pile on.
                raise CircuitOpenError(self.name, 1.0)
            self._probes_in_flight += 1
            return Permit(self, self._generation, probe=True)

        return Permit(self, self._generation, probe=False)

    # --- Outcomes ----------------------------------------------------------------

    def _record(self, generation: int, probe: bool, ok: bool | None) -> None:
        if probe and generation == self._generation:
            self._probes_in_flight = max(0, self._probes_in_flight - 1)
        if ok is None or generation != self._generation:
            return  # ignored, or admitted under a previous state

        if self.state is CircuitState.HALF_OPEN:
            if not ok:
                self._open(backoff=True)
            else:
                self._probe_successes += 1
                if self._probe_successes >= self.settings.success_threshold:
                    self._close()
            return

        # CLOSED. Evaluated after every call, success included: the window can
        # reach minimum_calls on a success while already over the failure rate.
        self._window.append(ok)
        self._streak = 0 if ok else self._streak + 1
        if self._should_trip():
            self._open(backoff=False)

    def _should_trip(self) -> bool:
        if self._streak >= self.settings.failure_threshold:
            return True
        calls = len(self._window)
        if calls < self.settings.minimum_calls:
            return False
        failures = calls - sum(self._window)
        return failures / calls >= self.settings.failure_rate_threshold

    # --- Transitions ----------------------------------------------------------------

    def _transition(self, state: CircuitState) -> None:
        previous, self.state = self.state, state
        self._generation += 1
        self._probes_in_flight = 0
        self._probe_successes = 0
        if state is CircuitState.OPEN:
            logger.warning("Circuit '%s' %s -> open for %.1fs", self.name, previous, self._recovery_timeout)
        else:
            logger.info("Circuit '%s' %s -> %s", self.name, previous, state)

    def _open(self, *, backoff: bool) -> None:
        if backoff:
            self._recovery_timeout = min(self._recovery_timeout * 2, self.settings.max_recovery_timeout)
        self._opened_at = self._clock()
        self.times_opened += 1
        self._transition(CircuitState.OPEN)

    def _close(self) -> None:
        self._recovery_timeout = self.settings.recovery_timeout
        self._streak = 0
        self._window.clear()
        self._transition(CircuitState.CLOSED)

    def reset(self) -> None:
        """Force CLOSED (admin action)."""
        self._close()

    def snapshot(self) -> dict:
        calls = len(self._window)
        failures = calls - sum(self._window)
        return {
            "name": self.name,
            "state": self.state.value,
            "consecutive_failures": self._streak,
            "window_calls": calls,
            "window_failure_rate": round(failures / calls, 3) if calls else 0.0,
            "retry_after_seconds": round(self.retry_after(), 1),
            "current_recovery_timeout_seconds": self._recovery_timeout,
            "times_opened": self.times_opened,
        }
