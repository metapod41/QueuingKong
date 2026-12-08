"""Rates written the way people say them: ``"600/minute"``, ``"5/m"``, ``"10/hour"``."""

import re
from dataclasses import dataclass
from typing import Annotated

from pydantic import BeforeValidator, PlainSerializer
from pydantic_settings import NoDecode

_UNITS = {
    "s": 1, "sec": 1, "second": 1,
    "m": 60, "min": 60, "minute": 60,
    "h": 3600, "hour": 3600,
    "d": 86400, "day": 86400,
}
_PATTERN = re.compile(r"^\s*(\d+)\s*/\s*(\d*)\s*([a-z]+)\s*$")


def _unit_seconds(word: str) -> int | None:
    if word in _UNITS:
        return _UNITS[word]
    # Plurals ("minutes") only for whole words: "ms" must not become "m" (minutes).
    if len(word) > 3 and word.endswith("s") and word[:-1] in _UNITS:
        return _UNITS[word[:-1]]
    return None


@dataclass(frozen=True, slots=True)
class Rate:
    """``limit`` requests per ``period_seconds``."""

    limit: int
    period_seconds: int

    def __post_init__(self) -> None:
        if not 1 <= self.limit <= 1_000_000:
            raise ValueError("rate limit must be between 1 and 1,000,000")
        if not 1 <= self.period_seconds <= 86_400:
            raise ValueError("rate period must be between 1 second and 1 day")

    @property
    def period_ms(self) -> int:
        return self.period_seconds * 1000

    def __str__(self) -> str:
        return f"{self.limit}/{self.period_seconds}s"


def parse_rate(value: object) -> Rate:
    """Accept a Rate, a ``{"limit", "period_seconds"}`` dict, or ``"N/[k]unit"`` (``"100/15m"``)."""
    if isinstance(value, Rate):
        return value
    if isinstance(value, dict):
        return Rate(int(value["limit"]), int(value["period_seconds"]))
    if not isinstance(value, str):
        raise ValueError("rate must look like '600/minute'")
    match = _PATTERN.match(value.lower())
    unit = _unit_seconds(match.group(3)) if match else None
    if unit is None:
        raise ValueError(f"invalid rate {value!r}; expected e.g. '600/minute', '5/m' or '100/15m'")
    count, multiplier, _ = match.groups()
    return Rate(int(count), int(multiplier or 1) * unit)


# NoDecode: pydantic-settings would otherwise treat Rate (a dataclass) as a
# structured type and try to JSON-decode "600/minute" from the environment
# before parse_rate ever sees it.
RateSetting = Annotated[Rate, NoDecode, BeforeValidator(parse_rate), PlainSerializer(str)]
