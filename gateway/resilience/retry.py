"""When a failed upstream call may be retried, and how long to wait.

Safety first: a retry must not duplicate a side effect.

| Failure                                 | Did the upstream possibly run it? | Retry          |
|-----------------------------------------|-----------------------------------|----------------|
| connect error, connect timeout          | No: no connection was made        | any method     |
| read/write timeout, broken response     | Maybe                             | idempotent only|
| 5xx status in the retry list            | Maybe                             | idempotent only|
| gateway's own pool exhausted            | No, but retrying won't help       | never          |

Idempotent methods (RFC 9110 section 9.2.2): GET, HEAD, OPTIONS, TRACE, PUT,
DELETE. Repeating them has the same effect as sending them once. POST and
PATCH are retried only when the request provably never reached the service.

Waiting: exponential backoff with *full jitter* (a random delay between 0 and
``min(cap, base * 2**n)``). Without jitter, clients that failed together
retry together and hit the recovering service in synchronised waves.

Budget: retries add load exactly when a service is struggling. A per-route
``RetryBudget`` allows retries for at most ``ratio`` of recent requests (plus
a small floor for low traffic), so a failing service sees at most
``1 + ratio`` times its normal load instead of ``attempts`` times. This is the
idea behind Envoy's retry budgets and gRPC's retry throttling.
"""

import random
import time
from collections.abc import Callable
from dataclasses import dataclass

from gateway.routing.proxy import Outcome

IDEMPOTENT_METHODS = frozenset({"GET", "HEAD", "OPTIONS", "TRACE", "PUT", "DELETE"})
NEVER_SENT = frozenset({Outcome.CONNECT_ERROR, Outcome.CONNECT_TIMEOUT})
MAYBE_PROCESSED = frozenset({Outcome.TIMEOUT, Outcome.PROTOCOL_ERROR})


@dataclass(frozen=True, slots=True)
class RetrySettings:
    attempts: int = 2  # total attempts, including the first
    backoff_initial_ms: int = 50
    backoff_max_ms: int = 1000
    retry_on_status: frozenset[int] = frozenset({502, 503, 504})
    budget_ratio: float = 0.2
    budget_min_per_window: int = 3


def is_retryable(method: str, outcome: Outcome | None, status_code: int | None, settings: RetrySettings) -> bool:
    """Whether this failed attempt may be repeated without risking a duplicate side effect."""
    if outcome in NEVER_SENT:
        return True
    idempotent = method.upper() in IDEMPOTENT_METHODS
    if outcome in MAYBE_PROCESSED:
        return idempotent
    if status_code is not None and status_code in settings.retry_on_status:
        return idempotent
    return False


def backoff_delay(retry_number: int, settings: RetrySettings, rng: Callable[[], float] = random.random) -> float:
    """Seconds to wait before retry ``retry_number`` (1-based): full jitter."""
    ceiling = min(settings.backoff_max_ms, settings.backoff_initial_ms * 2 ** (retry_number - 1))
    return rng() * ceiling / 1000


class RetryBudget:
    """At most ``ratio`` retries per request (plus a floor) over a rolling window."""

    def __init__(self, ratio: float, min_per_window: int, window_seconds: float = 10.0,
                 clock: Callable[[], float] = time.monotonic) -> None:
        self._ratio = ratio
        self._min = min_per_window
        self._window = window_seconds
        self._clock = clock
        self._started = clock()
        self._requests = 0
        self._retries = 0

    def _roll(self) -> None:
        if self._clock() - self._started >= self._window:
            self._started, self._requests, self._retries = self._clock(), 0, 0

    def record_request(self) -> None:
        self._roll()
        self._requests += 1

    def try_spend(self) -> bool:
        self._roll()
        if self._retries < max(self._min, self._ratio * self._requests):
            self._retries += 1
            return True
        return False
