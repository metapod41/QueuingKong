import pytest

from gateway.resilience.retry import RetryBudget, RetrySettings, backoff_delay, is_retryable
from gateway.routing.proxy import Outcome

POLICY = RetrySettings()


@pytest.mark.parametrize("method", ["GET", "POST", "PATCH", "PUT", "DELETE"])
@pytest.mark.parametrize("outcome", [Outcome.CONNECT_ERROR, Outcome.CONNECT_TIMEOUT])
def test_never_sent_requests_are_always_retryable(method: str, outcome: Outcome) -> None:
    assert is_retryable(method, outcome, None, POLICY)


@pytest.mark.parametrize(
    ("method", "retryable"),
    [("GET", True), ("HEAD", True), ("OPTIONS", True), ("PUT", True), ("DELETE", True),
     ("POST", False), ("PATCH", False)],
)
@pytest.mark.parametrize("outcome", [Outcome.TIMEOUT, Outcome.PROTOCOL_ERROR])
def test_maybe_processed_requests_only_if_idempotent(method: str, retryable: bool, outcome: Outcome) -> None:
    assert is_retryable(method, outcome, None, POLICY) is retryable


@pytest.mark.parametrize(
    ("method", "status", "retryable"),
    [("GET", 503, True), ("GET", 502, True), ("GET", 504, True), ("GET", 500, False),
     ("POST", 503, False), ("PUT", 503, True), ("GET", 404, False), ("GET", 200, False)],
)
def test_status_retries(method: str, status: int, retryable: bool) -> None:
    assert is_retryable(method, None, status, POLICY) is retryable


@pytest.mark.parametrize("outcome", [Outcome.POOL_EXHAUSTED, Outcome.OK, Outcome.CLIENT_ABORTED])
def test_other_outcomes_are_not_retried(outcome: Outcome) -> None:
    assert not is_retryable("GET", outcome, None, POLICY)


def test_backoff_is_full_jitter_and_capped() -> None:
    settings = RetrySettings(backoff_initial_ms=100, backoff_max_ms=1000)
    assert backoff_delay(1, settings, rng=lambda: 1.0) == pytest.approx(0.1)
    assert backoff_delay(3, settings, rng=lambda: 1.0) == pytest.approx(0.4)
    assert backoff_delay(10, settings, rng=lambda: 1.0) == pytest.approx(1.0)  # capped
    assert backoff_delay(3, settings, rng=lambda: 0.0) == 0.0  # jitter reaches zero
    assert all(0 <= backoff_delay(2, settings) <= 0.2 for _ in range(200))


class Clock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now


def test_budget_allows_a_floor_then_a_ratio() -> None:
    clock = Clock()
    budget = RetryBudget(ratio=0.2, min_per_window=2, window_seconds=10, clock=clock)
    for _ in range(5):
        budget.record_request()
    assert [budget.try_spend() for _ in range(3)] == [True, True, False]  # floor 2 > 0.2 * 5

    for _ in range(45):
        budget.record_request()  # 50 requests -> up to 10 retries
    assert sum(budget.try_spend() for _ in range(20)) == 8  # 10 minus the 2 already spent


def test_budget_window_rolls_over() -> None:
    clock = Clock()
    budget = RetryBudget(ratio=0.0, min_per_window=1, window_seconds=10, clock=clock)
    budget.record_request()
    assert budget.try_spend() and not budget.try_spend()
    clock.now = 11
    budget.record_request()
    assert budget.try_spend()
