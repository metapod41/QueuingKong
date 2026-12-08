import pytest

from gateway.rate_limiting.rates import Rate, parse_rate


@pytest.mark.parametrize(
    ("text", "limit", "period"),
    [
        ("600/minute", 600, 60),
        ("600/minutes", 600, 60),
        ("5/m", 5, 60),
        ("10/s", 10, 1),
        ("10/second", 10, 1),
        ("100/15m", 100, 900),
        ("1000/hour", 1000, 3600),
        ("3/2h", 3, 7200),
        ("50000/day", 50000, 86400),
        (" 7 / MIN ", 7, 60),
    ],
)
def test_parses_human_rates(text: str, limit: int, period: int) -> None:
    assert parse_rate(text) == Rate(limit, period)


@pytest.mark.parametrize(
    "text",
    ["", "abc", "10", "10/", "/m", "10/ms", "10/fortnight", "0/m", "-1/m", "10/0m", "2000000/m", "10/2d", "1.5/m"],
)
def test_rejects_invalid_rates(text: str) -> None:
    with pytest.raises(ValueError):
        parse_rate(text)


def test_accepts_rate_and_dict() -> None:
    rate = Rate(5, 60)
    assert parse_rate(rate) is rate
    assert parse_rate({"limit": 5, "period_seconds": 60}) == rate


def test_str_and_ms() -> None:
    assert str(Rate(5, 60)) == "5/60s"
    assert Rate(5, 60).period_ms == 60_000
