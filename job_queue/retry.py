"""Retry policy: which failures are worth retrying, how often, and after how long.

**Classification** (first match wins):

1. The task says so: raise ``PermanentError`` (never retry) or
   ``RetryableError`` (retry, optionally after a given delay).
2. The task's policy: ``give_up_on`` types are permanent, ``retry_on`` types
   are transient.
3. Built-in defaults: errors that mean a bug or bad data (``ValueError``,
   ``TypeError``, ``KeyError``...) are permanent, because running the same
   code on the same input gives the same error. Everything else (connection
   errors, timeouts, unknown exceptions) is treated as transient.

**Backoff** grows exponentially and is jittered: half of each delay is fixed
(a guaranteed pause), half random, so jobs that failed together because a
dependency went down don't all come back at the same instant.
"""

import random
from collections.abc import Callable
from dataclasses import dataclass
from typing import Literal

FailureKind = Literal["transient", "permanent"]
MAX_DELAY_SECONDS = 86_400.0


class PermanentError(Exception):
    """Raise from a task when retrying can't help (card declined, record deleted)."""


class RetryableError(Exception):
    """Raise from a task for a temporary problem, optionally with the delay to use.

    ``retry_after`` overrides the computed backoff, for dependencies that say
    when to come back (an HTTP ``Retry-After``).
    """

    def __init__(self, message: str = "", *, retry_after: float | None = None) -> None:
        super().__init__(message)
        self.retry_after = retry_after


# Deterministic failures: same code + same input = same error.
PERMANENT_BY_DEFAULT: tuple[type[BaseException], ...] = (
    ValueError, TypeError, LookupError, AttributeError, NameError, ArithmeticError, AssertionError,
    NotImplementedError, ImportError, SyntaxError,
)


@dataclass(frozen=True, slots=True)
class RetryPolicy:
    max_attempts: int = 3  # failed executions before giving up, the first one included
    base_seconds: float = 2.0  # delay before the first retry
    factor: float = 2.0
    max_seconds: float = 300.0
    jitter: bool = True
    retry_on: tuple[type[BaseException], ...] = ()
    give_up_on: tuple[type[BaseException], ...] = ()

    def __post_init__(self) -> None:
        if not 1 <= self.max_attempts <= 100:
            raise ValueError("max_attempts must be between 1 and 100")
        if self.base_seconds < 0 or self.factor < 1 or not self.base_seconds <= self.max_seconds <= MAX_DELAY_SECONDS:
            raise ValueError("need 0 <= base_seconds <= max_seconds <= 86400 and factor >= 1")

    def classify(self, exc: BaseException) -> FailureKind:
        if isinstance(exc, PermanentError):
            return "permanent"
        if isinstance(exc, RetryableError):
            return "transient"
        if isinstance(exc, self.give_up_on):
            return "permanent"
        if isinstance(exc, self.retry_on):
            return "transient"
        return "permanent" if isinstance(exc, PERMANENT_BY_DEFAULT) else "transient"

    def delay(
        self, failures: int, exc: BaseException | None = None, rng: Callable[[], float] = random.random
    ) -> float:
        """Seconds to wait after the ``failures``-th failure (1 = the first)."""
        if isinstance(exc, RetryableError) and exc.retry_after is not None:
            return min(max(exc.retry_after, 0.0), MAX_DELAY_SECONDS)
        try:
            delay = min(self.base_seconds * self.factor ** (failures - 1), self.max_seconds)
        except OverflowError:
            delay = self.max_seconds
        return delay / 2 + delay / 2 * rng() if self.jitter else delay


NO_RETRY = RetryPolicy(max_attempts=1)
