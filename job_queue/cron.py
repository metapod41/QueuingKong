"""Cron expressions: five fields, evaluated in a time zone.

::

    minute (0-59)  hour (0-23)  day-of-month (1-31)  month (1-12)  day-of-week (0-7, 0 and 7 = Sunday)

Each field takes ``*``, ``5``, ``1-5``, ``*/15``, ``10-40/10``, ``8/2`` (from 8 on) and
comma-separated lists of those; months and weekdays also by name (``jan``,
``mon``). Shortcuts: ``@hourly @daily @midnight @weekly @monthly @yearly @annually``.

As in every cron, when **both** day fields are restricted, a day matching
**either** one counts (``0 0 13 * fri``: every 13th and every Friday).

Daylight saving time (the rules of Vixie cron):

* A time skipped in spring (02:30 doesn't exist) runs once, moved forward by
  the size of the gap (03:30), so a daily job isn't lost.
* A time that happens twice in autumn runs once, the first time, so a daily
  job isn't doubled.
* Expressions whose hour field starts with ``*`` mean "keep going" rather than
  "at this time": they run through both repeated hours and skip the missing one.

Occurrences are calculated per local day and compared in UTC, so the result
doesn't depend on the machine's own time zone.
"""

import re
from bisect import bisect_right
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta, tzinfo
from functools import lru_cache

MACROS = {
    "@hourly": "0 * * * *", "@daily": "0 0 * * *", "@midnight": "0 0 * * *", "@weekly": "0 0 * * 0",
    "@monthly": "0 0 1 * *", "@yearly": "0 0 1 1 *", "@annually": "0 0 1 1 *",
}
_MONTHS = {name: i for i, name in enumerate(
    "jan feb mar apr may jun jul aug sep oct nov dec".split(), start=1)}
_DAYS = {name: i for i, name in enumerate("sun mon tue wed thu fri sat".split())}
_FIELDS: tuple[tuple[str, int, int, dict[str, int]], ...] = (
    ("minute", 0, 59, {}), ("hour", 0, 23, {}), ("day of month", 1, 31, {}),
    ("month", 1, 12, _MONTHS), ("day of week", 0, 7, _DAYS),
)
_PART = re.compile(r"(\*|[a-z0-9]{1,3})(?:-([a-z0-9]{1,3}))?(?:/([0-9]{1,2}))?")
# Feb 29 can be 8 years away (1896-1904, 2096-2104): nothing valid is rarer.
_SEARCH_DAYS = 366 * 8 + 2


class InvalidCron(ValueError):
    pass


def _number(text: str, field: tuple[str, int, int, dict[str, int]]) -> int:
    name, low, high, names = field
    value = names.get(text) if text in names else int(text) if text.isdecimal() else None
    if value is None or not low <= value <= high:
        raise InvalidCron(f"{name}: {text!r} is not between {low} and {high}")
    return value


def _parse_field(text: str, field: tuple[str, int, int, dict[str, int]]) -> frozenset[int]:
    name, low, high, _ = field
    values: set[int] = set()
    for part in text.split(","):
        match = _PART.fullmatch(part)
        if match is None or (match[1] == "*" and match[2]):
            raise InvalidCron(f"{name}: can't read {part!r}")
        if match[1] == "*":
            first, last = low, high
        else:
            first = _number(match[1], field)
            # "8/2" means "from 8 on, every 2", like "8-23/2".
            last = _number(match[2], field) if match[2] else (high if match[3] else first)
        step = int(match[3]) if match[3] else 1
        if step == 0:
            raise InvalidCron(f"{name}: the step can't be 0")
        if last < first:
            raise InvalidCron(f"{name}: {part!r} runs backwards")
        values.update(range(first, last + 1, step))
    return frozenset(values)


@dataclass(frozen=True)
class CronExpression:
    text: str
    minutes: frozenset[int]
    hours: frozenset[int]
    days: frozenset[int]
    months: frozenset[int]
    weekdays: frozenset[int]  # 0 = Sunday
    either_day: bool  # both day fields restricted: match one or the other
    every_hour: bool  # the hour field starts with "*" (see DST rules above)

    @classmethod
    @lru_cache(maxsize=512)
    def parse(cls, text: str) -> "CronExpression":
        """Raises InvalidCron, also for expressions that never occur (30 February)."""
        source = " ".join(text.lower().split())
        fields = MACROS.get(source, source).split(" ")
        if len(fields) != 5:
            raise InvalidCron("expected five fields (minute hour day month weekday) or a shortcut such as @daily")
        minutes, hours, days, months, weekdays = (_parse_field(f, spec) for f, spec in zip(fields, _FIELDS))
        expression = cls(
            text=source, minutes=minutes, hours=hours, days=days, months=months,
            weekdays=frozenset(d % 7 for d in weekdays),
            either_day=not fields[2].startswith("*") and not fields[4].startswith("*"),
            every_hour=fields[1].startswith("*"),
        )
        if expression.next_after(datetime(2000, 1, 1, tzinfo=UTC), UTC) is None:
            raise InvalidCron("this date never occurs")
        return expression

    def _matches(self, day: date) -> bool:
        if day.month not in self.months:
            return False
        by_date, by_weekday = day.day in self.days, day.isoweekday() % 7 in self.weekdays
        return (by_date or by_weekday) if self.either_day else (by_date and by_weekday)

    def on(self, day: date, zone: tzinfo) -> list[datetime]:
        """Every occurrence on a local calendar day, as UTC instants, in order."""
        return _occurrences(self, day, zone) if self._matches(day) else []

    def next_after(self, moment: datetime, zone: tzinfo) -> datetime | None:
        """The first occurrence strictly after ``moment``."""
        day = moment.astimezone(zone).date()
        for offset in range(-1, _SEARCH_DAYS):  # from the day before: a gap can move a time past midnight
            instants = self.on(day + timedelta(days=offset), zone)
            index = bisect_right(instants, moment)
            if index < len(instants):
                return instants[index]
        return None

    def backwards(self, moment: datetime, zone: tzinfo) -> Iterator[datetime]:
        """Occurrences at or before ``moment``, newest first."""
        day = moment.astimezone(zone).date()
        for offset in range(_SEARCH_DAYS):
            for instant in reversed(self.on(day - timedelta(days=offset), zone)):
                if instant <= moment:
                    yield instant


@lru_cache(maxsize=512)
def _occurrences(cron: CronExpression, day: date, zone: tzinfo) -> list[datetime]:
    instants = set()
    for hour in cron.hours:
        for minute in cron.minutes:
            local = datetime.combine(day, time(hour, minute), tzinfo=zone)
            first = local.astimezone(UTC)
            exists = first.astimezone(zone).replace(tzinfo=None) == local.replace(tzinfo=None)
            if exists or not cron.every_hour:
                instants.add(first)  # a skipped time converts to the moment just after the gap
            if exists and cron.every_hour:
                instants.add(local.replace(fold=1).astimezone(UTC))  # the same instant unless the hour repeats
    return sorted(instants)
