"""Cron expressions: parsing, occurrences, daylight saving time (Brick 14)."""

from datetime import UTC, datetime, timedelta, tzinfo
from itertools import islice
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import pytest

from job_queue.cron import CronExpression, InvalidCron
from job_queue.schedules import UnknownTimeZone, load_zone


class NewYork2026(tzinfo):
    """New York in 2026, so these tests don't depend on installed zone data.

    Clocks go forward on 8 March (02:00 -> 03:00) and back on 1 November (02:00 -> 01:00).
    """

    STD, DST = timedelta(hours=-5), timedelta(hours=-4)
    START, END = datetime(2026, 3, 8, 7, tzinfo=UTC), datetime(2026, 11, 1, 6, tzinfo=UTC)

    def utcoffset(self, local: datetime) -> timedelta:
        wall = local.replace(tzinfo=None)
        if datetime(2026, 3, 8, 2) <= wall < datetime(2026, 3, 8, 3):  # the gap
            return self.DST if local.fold else self.STD
        if datetime(2026, 11, 1, 1) <= wall < datetime(2026, 11, 1, 2):  # the repeated hour
            return self.STD if local.fold else self.DST
        return self.DST if datetime(2026, 3, 8, 3) <= wall < datetime(2026, 11, 1, 1) else self.STD

    def dst(self, local: datetime) -> timedelta:
        return self.utcoffset(local) - self.STD

    def tzname(self, local: datetime) -> str:
        return "NY"

    def fromutc(self, local: datetime) -> datetime:
        moment = local.replace(tzinfo=UTC)
        offset = self.DST if self.START <= moment < self.END else self.STD
        fold = int(self.END <= moment < self.END + timedelta(hours=1))
        return (local + offset).replace(fold=fold)


NY = NewYork2026()


def _next(text: str, start: datetime, count: int = 1, zone: tzinfo = UTC) -> list[str]:
    cron, moments = CronExpression.parse(text), []
    for _ in range(count):
        start = cron.next_after(start, zone)
        moments.append(f"{start:%Y-%m-%d %H:%M}")
    return moments


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("* * * * *", "2026-12-15 10:08"),
        ("*/15 * * * *", "2026-12-15 10:15"),
        ("0 9 * * mon-fri", "2026-12-16 09:00"),
        ("0 9 * * 1-5", "2026-12-16 09:00"),
        ("0 0 * * 7", "2026-12-20 00:00"),  # 7 and 0 are both Sunday
        ("0 0 * * sun", "2026-12-20 00:00"),
        ("5,10 8/6 * * *", "2026-12-15 14:05"),  # 8, 14, 20
        ("0 0 31 * *", "2026-12-31 00:00"),
        ("30 6 1 JAN *", "2027-01-01 06:30"),
        ("0 0 29 2 *", "2028-02-29 00:00"),
        ("@daily", "2026-12-16 00:00"),
        ("  @Monthly ", "2027-01-01 00:00"),
        ("0 10-12/2 * * *", "2026-12-15 12:00"),
    ],
)
def test_next_occurrence(text: str, expected: str) -> None:
    assert _next(text, datetime(2026, 12, 15, 10, 7, 30, tzinfo=UTC)) == [expected]  # a Tuesday


def test_occurrences_are_strictly_after() -> None:
    assert _next("0 9 * * *", datetime(2026, 12, 15, 9, tzinfo=UTC)) == ["2026-12-16 09:00"]


def test_both_day_fields_mean_either() -> None:
    start = datetime(2026, 11, 10, tzinfo=UTC)
    # The 13th is itself a Friday in November 2026; then the 20th, 27th, 4th, 11th, and Sunday the 13th.
    assert _next("0 0 13 * fri", start, 6) == [
        f"2026-{d} 00:00" for d in ("11-13", "11-20", "11-27", "12-04", "12-11", "12-13")]


@pytest.mark.parametrize(
    "text",
    ["", "* * * *", "* * * * * *", "60 * * * *", "* 24 * * *", "* * 0 * *", "* * * 13 *", "* * * * 8", "*/0 * * * *",
     "5-1 * * * *", "a * * * *", "*-5 * * * *", "1,,2 * * * *", "-1 * * * *", "@reboot", "0 0 30 2 *",
     "1.5 * * * *", "* * * jam *", "١ * * * *"],
)
def test_invalid_expressions(text: str) -> None:
    with pytest.raises(InvalidCron):
        CronExpression.parse(text)


def test_backwards_mirrors_forwards() -> None:
    cron, start = CronExpression.parse("*/7 3-5 * * mon"), datetime(2026, 12, 1, tzinfo=UTC)
    forwards = []
    moment = start
    for _ in range(60):
        moment = cron.next_after(moment, UTC)
        forwards.append(moment)
    assert list(islice(cron.backwards(forwards[-1], UTC), 60)) == forwards[::-1]


# --- Time zones and daylight saving --------------------------------------------------------


def test_local_time_stays_fixed_across_the_change() -> None:
    # 09:00 in New York is 14:00 UTC in winter and 13:00 UTC in summer.
    assert _next("0 9 * * *", datetime(2026, 3, 7, tzinfo=UTC), 3, NY) == [
        "2026-03-07 14:00", "2026-03-08 13:00", "2026-03-09 13:00"]


def test_a_skipped_time_runs_once_after_the_gap() -> None:
    # 02:30 doesn't exist on 8 March: it runs at 03:30 EDT = 07:30 UTC.
    assert _next("30 2 * * *", datetime(2026, 3, 7, 12, tzinfo=UTC), 2, NY) == ["2026-03-08 07:30", "2026-03-09 06:30"]


def test_a_repeated_time_runs_once() -> None:
    # 01:30 happens twice on 1 November: only the first (EDT, 05:30 UTC) counts.
    assert _next("30 1 * * *", datetime(2026, 10, 31, 12, tzinfo=UTC), 2, NY) == [
        "2026-11-01 05:30", "2026-11-02 06:30"]


def test_hourly_work_continues_through_both_changes() -> None:
    spring = _next("0 * * * *", datetime(2026, 3, 8, 5, 30, tzinfo=UTC), 4, NY)
    autumn = _next("0 * * * *", datetime(2026, 11, 1, 3, 30, tzinfo=UTC), 5, NY)
    assert spring == [f"2026-03-08 0{h}:00" for h in (6, 7, 8, 9)]
    assert autumn == [f"2026-11-01 0{h}:00" for h in (4, 5, 6, 7, 8)]


def test_real_zone_data_when_available() -> None:
    try:
        zone = ZoneInfo("America/New_York")
    except ZoneInfoNotFoundError:
        pytest.skip("no IANA zone data (install tzdata)")
    for text in ("30 2 * * *", "30 1 * * *", "*/20 * * * *"):
        for start in (datetime(2026, 3, 7, tzinfo=UTC), datetime(2026, 10, 31, tzinfo=UTC)):
            assert _next(text, start, 80, zone) == _next(text, start, 80, NY)


def test_zone_names() -> None:
    assert load_zone("UTC") is UTC
    for name in ("Mars/Olympus", "../etc/passwd", "/etc/passwd", "America", ""):
        with pytest.raises(UnknownTimeZone):
            load_zone(name)
