"""Scheduled jobs, recurring schedules, cancellation and lane sharing (Brick 14)."""

import asyncio
import threading
import uuid
from collections import Counter
from datetime import UTC, datetime, timedelta

import pytest
from redis.exceptions import ConnectionError as RedisConnectionError
from sqlalchemy import text, update
from sqlalchemy.exc import IntegrityError

from conftest import migrated_engine
from database.engine import create_session_factory
from database.migrate import downgrade, upgrade
from database.models import UserRow
from gateway.auth.models import Role, UserRecord
from gateway.auth.sql_repository import SqlUserRepository
from job_queue.broker import StreamBroker
from job_queue.config import QueueSettings
from job_queue.consumer import LaneScheduler
from job_queue.ids import new_job_id
from job_queue.inspection import QueueInspector
from job_queue.jobs import Job, JobError, JobStatus
from job_queue.manager import InvalidRunTime, NotCancellable, QueueManager
from job_queue.registry import TaskRegistry
from job_queue.retry import RetryPolicy
from job_queue.runner import JobRunner
from job_queue.schedule_manager import ScheduleManager
from job_queue.schedule_store import DuplicateSchedule, InMemoryScheduleStore, SqlScheduleStore
from job_queue.scheduler import Scheduler, SchedulerRegistry
from job_queue.schedules import Schedule, plan
from job_queue.store import InMemoryJobStore, JobQuery, SqlJobStore
from job_queue.worker import Worker
from job_queue.workers import WorkerRegistry

T0 = datetime(2026, 12, 15, 9, 0, tzinfo=UTC)
MINUTE, HOUR, DAY = timedelta(minutes=1), timedelta(hours=1), timedelta(days=1)
OWNER = UserRecord(id=uuid.uuid4(), username="owner", password_hash="$argon2id$x", roles=frozenset({Role.USER}),
                   created_at=T0)
USER = frozenset({"user"})


def _registry() -> TaskRegistry:
    registry = TaskRegistry()

    async def ok(payload) -> str:
        return "ok"

    registry.register("work", ok)
    registry.register("admin.work", ok, roles=["admin"])
    return registry


REGISTRY = _registry()


def _schedule(**fields) -> Schedule:
    values = {
        "id": new_job_id(), "name": "s", "task": "work", "queue": "default", "priority": "normal",
        "payload": {"n": 1}, "created_at": T0, "cron": "0 * * * *", "next_run_at": T0 + HOUR, "owner_id": OWNER.id,
    } | fields
    return Schedule(**values)


def _job(**fields) -> Job:
    values = {
        "id": new_job_id(), "task": "work", "queue": "default", "priority": "normal", "status": JobStatus.SCHEDULED,
        "payload": {}, "created_at": T0, "scheduled_for": T0,
    } | fields
    return Job(**values)


# --- Timing and missed runs (pure) ----------------------------------------------------------


def _plan(schedule: Schedule, now: datetime, roles=USER, active: bool = False, **settings):
    return plan(schedule, now, owner_roles=roles, previous_active=active, registry=REGISTRY,
                settings=QueueSettings(_env_file=None, **settings))


def test_intervals_keep_their_rhythm() -> None:
    schedule = _schedule(cron=None, interval_seconds=600)
    assert schedule.next_after(T0) == T0 + 10 * MINUTE
    assert schedule.next_after(T0 + 10 * MINUTE + timedelta(seconds=7)) == T0 + 20 * MINUTE  # lateness doesn't add up
    anchored = schedule.evolve(start_at=T0 + DAY, end_at=T0 + DAY + 15 * MINUTE)
    assert anchored.upcoming(T0, 5) == [T0 + DAY, T0 + DAY + 10 * MINUTE]  # start_at itself counts; end_at limits


def test_cron_respects_start_and_end() -> None:
    schedule = _schedule(start_at=T0 + 2 * HOUR, end_at=T0 + 3 * HOUR)
    assert schedule.upcoming(T0, 5) == [T0 + 2 * HOUR, T0 + 3 * HOUR]


def test_an_occurrence_on_time_becomes_one_job() -> None:
    result = _plan(_schedule(priority="high"), T0 + HOUR + timedelta(milliseconds=800))
    [job] = result.jobs
    assert (job.scheduled_for, job.priority, job.payload, job.submitted_by, job.status) == (
        T0 + HOUR, "high", {"n": 1}, OWNER.id, JobStatus.SCHEDULED)
    assert result.changes["next_run_at"] == T0 + 2 * HOUR
    assert (result.changes["runs"], result.changes["missed"], result.changes["last_job_id"]) == (1, 0, job.id)


@pytest.mark.parametrize(
    ("policy", "late", "expected_hours", "missed"),
    [
        ("run_once", 4 * HOUR + 30 * MINUTE, [4], 3),
        ("skip", 4 * HOUR + 30 * MINUTE, [], 4),
        ("skip", 4 * HOUR + timedelta(seconds=30), [4], 3),  # the newest is within the grace period
        ("run_all", 4 * HOUR + 30 * MINUTE, [1, 2, 3, 4], 0),
    ],
)
def test_missed_occurrences(policy, late, expected_hours, missed) -> None:
    result = _plan(_schedule(misfire_policy=policy), T0 + late)
    assert [j.scheduled_for for j in result.jobs] == [T0 + h * HOUR for h in expected_hours]
    assert result.changes["missed"] == missed and result.changes["next_run_at"] == T0 + 5 * HOUR


def test_catching_up_is_bounded_and_keeps_the_newest() -> None:
    result = _plan(_schedule(misfire_policy="run_all"), T0 + 10 * HOUR, schedule_max_catchup=3)
    assert [j.scheduled_for for j in result.jobs] == [T0 + h * HOUR for h in (8, 9, 10)]
    assert result.changes["missed"] == 7


@pytest.mark.parametrize("timing", [{"cron": "* * * * *"}, {"cron": None, "interval_seconds": 10}])
def test_a_very_long_outage_is_handled(timing) -> None:
    result = _plan(_schedule(next_run_at=T0 + MINUTE, **timing), T0 + 365 * DAY)
    [job] = result.jobs
    assert job.scheduled_for == T0 + 365 * DAY and result.changes["missed"] == 9_999  # counting stops at 10,000


def test_a_schedule_ends() -> None:
    result = _plan(_schedule(end_at=T0 + 90 * MINUTE), T0 + 5 * HOUR)
    assert [j.scheduled_for for j in result.jobs] == [T0 + HOUR] and result.changes["next_run_at"] is None
    assert _schedule(next_run_at=None).state == "finished"


def test_overlap_protection() -> None:
    schedule = _schedule(allow_overlap=False)
    blocked = _plan(schedule, T0 + HOUR, active=True)
    assert blocked.jobs == [] and (blocked.changes["skipped"], blocked.changes["missed"]) == (1, 0)
    assert blocked.changes["next_run_at"] == T0 + 2 * HOUR
    catching_up = _plan(schedule.evolve(misfire_policy="run_all"), T0 + 3 * HOUR)
    assert len(catching_up.jobs) == 1 and catching_up.changes["skipped"] == 2


@pytest.mark.parametrize(
    ("task", "roles", "error"),
    [("work", None, "disabled or deleted"), ("admin.work", USER, "may no longer submit admin.work")],
)
def test_the_owners_rights_are_checked_at_every_run(task, roles, error) -> None:
    result = _plan(_schedule(task=task), T0 + HOUR, roles=roles)
    assert result.jobs == [] and result.changes["enabled"] is False and error in result.changes["last_error"]
    assert _plan(_schedule(task="admin.work"), T0 + HOUR, roles=frozenset({"admin"})).jobs


# --- Stores ---------------------------------------------------------------------------------


class Stores:
    def __init__(self, jobs, schedules, sessions=None) -> None:
        self.jobs, self.schedules, self.sessions = jobs, schedules, sessions


async def _sql_stores(engine) -> Stores:
    sessions = create_session_factory(engine)
    await SqlUserRepository(sessions).create(OWNER)
    return Stores(SqlJobStore(sessions), SqlScheduleStore(sessions), sessions)


@pytest.fixture(params=["memory", "sqlite", pytest.param("postgres", marks=pytest.mark.postgres)])
async def stores(request, tmp_path):
    if request.param == "memory":
        jobs = InMemoryJobStore()
        yield Stores(jobs, InMemoryScheduleStore(jobs))
        return
    async with migrated_engine(request.param, tmp_path) as engine:
        yield await _sql_stores(engine)


def _planner(now: datetime):
    return lambda schedule, roles, active: _plan(schedule, now, roles, active)


async def test_schedules_round_trip(stores) -> None:
    schedule = await stores.schedules.create(_schedule(start_at=T0, end_at=T0 + DAY, misfire_policy="skip"))
    assert await stores.schedules.get(schedule.id) == schedule
    with pytest.raises(DuplicateSchedule):
        await stores.schedules.create(_schedule())  # same owner and name
    other = await stores.schedules.create(_schedule(id="f" * 32, name="other"))  # sorts last
    assert await stores.schedules.count(OWNER.id) == 2
    page, cursor = await stores.schedules.page(owner_id=OWNER.id, limit=1)
    rest, end = await stores.schedules.page(owner_id=OWNER.id, before_id=cursor, limit=1)
    assert [s.id for s in page + rest] == [other.id, schedule.id] and end is None
    with pytest.raises(DuplicateSchedule):
        await stores.schedules.update(other.id, {"name": "s"}, T0)
    renamed = await stores.schedules.update(other.id, {"name": "new"}, T0 + MINUTE)
    assert (renamed.name, renamed.updated_at, renamed.cron) == ("new", T0 + MINUTE, "0 * * * *")
    assert await stores.schedules.update(new_job_id(), {"name": "x"}, T0) is None
    assert await stores.schedules.delete(other.id) is True and await stores.schedules.delete(other.id) is False


async def test_firing_creates_jobs_and_advances_the_schedule(stores) -> None:
    schedule = await stores.schedules.create(_schedule())
    await stores.schedules.create(_schedule(name="paused", enabled=False))
    assert await stores.schedules.fire_due(T0 + 59 * MINUTE, 100, _planner(T0 + 59 * MINUTE)) == (0, [])
    now = T0 + HOUR + timedelta(seconds=1)
    handled, [job] = await stores.schedules.fire_due(now, 100, _planner(now))
    assert handled == 1
    assert await stores.schedules.fire_due(now, 100, _planner(now)) == (0, [])  # once per occurrence
    stored = await stores.jobs.get(job.id)
    assert (stored.status, stored.scheduled_for, stored.schedule_id) == (JobStatus.SCHEDULED, T0 + HOUR, schedule.id)
    after = await stores.schedules.get(schedule.id)
    assert (after.next_run_at, after.last_run_at, after.last_job_id, after.runs) == (
        T0 + 2 * HOUR, T0 + HOUR, job.id, 1)
    assert [j.id for j in (await stores.jobs.query(JobQuery(schedule_id=schedule.id)))[0]] == [job.id]

    await stores.schedules.delete(schedule.id)  # the job outlives its schedule
    assert (await stores.jobs.get(job.id)).schedule_id is None


async def test_overlap_is_judged_by_unfinished_jobs(stores) -> None:
    schedule = await stores.schedules.create(_schedule(allow_overlap=False))
    first, second, third = (T0 + n * HOUR for n in (1, 2, 3))
    _, [job] = await stores.schedules.fire_due(first, 100, _planner(first))
    assert (await stores.schedules.fire_due(second, 100, _planner(second)))[1] == []
    await stores.jobs.mark_running(job.id, "w", second)
    await stores.jobs.mark_completed(job.id, None, second)
    assert len((await stores.schedules.fire_due(third, 100, _planner(third)))[1]) == 1
    after = await stores.schedules.get(schedule.id)
    assert (after.runs, after.skipped) == (2, 1)


async def test_a_broken_schedule_is_disabled_without_stopping_the_others(stores) -> None:
    broken = await stores.schedules.create(_schedule(timezone="Mars/Olympus"))
    await stores.schedules.create(_schedule(name="fine", next_run_at=T0 + HOUR + timedelta(seconds=1)))
    now = T0 + 2 * HOUR
    handled, jobs = await stores.schedules.fire_due(now, 100, _planner(now))
    assert handled == 2 and len(jobs) == 1
    after = await stores.schedules.get(broken.id)
    assert after.enabled is False and "Mars/Olympus" in after.last_error


async def test_promotion_takes_only_due_jobs_that_could_be_published(stores) -> None:
    due = await stores.jobs.create(_job())
    later = await stores.jobs.create(_job(scheduled_for=T0 + HOUR))
    high = await stores.jobs.create(_job(priority="high"))
    refused = await stores.jobs.create(_job(priority="low"))
    seen = []

    async def publish(job: Job) -> bool:
        seen.append(job.id)
        return job.priority != "low"

    promoted = await stores.jobs.promote_scheduled(T0, 100, publish, blocked={("default", "high")})
    assert [j.id for j in promoted] == [due.id] and set(seen) == {due.id, refused.id}
    statuses = [(await stores.jobs.get(j.id)).status.value for j in (due, later, high, refused)]
    assert statuses == ["pending", "scheduled", "scheduled", "scheduled"]
    backlog = await stores.jobs.backlog(T0 + MINUTE)
    assert (backlog.scheduled, backlog.overdue, backlog.oldest_overdue_seconds) == (3, 2, 60.0)


async def test_a_failed_promotion_changes_nothing(stores) -> None:
    job = await stores.jobs.create(_job())

    async def publish(_: Job) -> bool:
        raise RedisConnectionError("refused")

    with pytest.raises(RedisConnectionError):
        await stores.jobs.promote_scheduled(T0, 100, publish)
    assert (await stores.jobs.get(job.id)).status is JobStatus.SCHEDULED


async def test_cancellation_depends_on_the_status(stores) -> None:
    for status in (JobStatus.SCHEDULED, JobStatus.PENDING):
        job = await stores.jobs.create(_job(status=status))
        cancelled = await stores.jobs.request_cancel(job.id, T0)
        assert (cancelled.status, cancelled.finished_at) == (JobStatus.CANCELLED, T0)
        assert await stores.jobs.mark_running(job.id, "w", T0) is None  # its message will be skipped
        assert await stores.jobs.request_cancel(job.id, T0) is None
    running = await stores.jobs.create(_job(status=JobStatus.PENDING))
    await stores.jobs.mark_running(running.id, "w", T0)
    assert await stores.jobs.mark_cancelled(running.id, T0) is None  # nobody asked
    assert await stores.jobs.cancel_requested([running.id]) == set()
    asked = await stores.jobs.request_cancel(running.id, T0)
    assert (asked.status, asked.cancel_requested_at, asked.finished_at) == (JobStatus.RUNNING, T0, None)
    assert (await stores.jobs.request_cancel(running.id, T0 + MINUTE)).cancel_requested_at == T0
    assert await stores.jobs.cancel_requested([running.id, new_job_id()]) == {running.id}
    error = JobError("X", "y", kind="transient")
    assert await stores.jobs.mark_retrying(running.id, error, T0, T0) is None  # no further attempt
    assert (await stores.jobs.mark_cancelled(running.id, T0)).status is JobStatus.CANCELLED


async def test_a_waiting_retry_can_be_cancelled(stores) -> None:
    job = await stores.jobs.create(_job(status=JobStatus.PENDING))
    await stores.jobs.mark_running(job.id, "w", T0)
    await stores.jobs.mark_retrying(job.id, JobError("X", "y", kind="transient"), T0, T0 + HOUR)
    cancelled = await stores.jobs.request_cancel(job.id, T0)
    assert (cancelled.status, cancelled.next_attempt_at) == (JobStatus.CANCELLED, None)


async def test_disabled_owners_lose_their_schedules(db_engine) -> None:
    stores = await _sql_stores(db_engine)
    schedule = await stores.schedules.create(_schedule())
    async with stores.sessions.begin() as session:
        await session.execute(update(UserRow).values(disabled=True))
    now = T0 + HOUR
    assert await stores.schedules.fire_due(now, 100, _planner(now)) == (1, [])
    after = await stores.schedules.get(schedule.id)
    assert after.enabled is False and "disabled" in after.last_error


async def test_one_occurrence_can_not_become_two_jobs(db_engine) -> None:
    stores = await _sql_stores(db_engine)
    schedule = await stores.schedules.create(_schedule())
    await stores.jobs.create(_job(schedule_id=schedule.id))
    with pytest.raises(IntegrityError):
        await stores.jobs.create(_job(schedule_id=schedule.id))


async def test_the_migration_keeps_jobs_and_their_failures(db_engine) -> None:
    """SQLite rebuilds the jobs table; the cascade must not take the failure history with it."""
    stores = await _sql_stores(db_engine)
    job = await stores.jobs.create(_job(status=JobStatus.PENDING))
    await stores.jobs.mark_running(job.id, "w", T0)
    await stores.jobs.mark_failed(job.id, JobError("X", "kept"), T0, dead_letter=True)
    waiting = await stores.jobs.create(_job())
    await downgrade(db_engine, "0004")
    async with db_engine.connect() as connection:
        assert await connection.scalar(text("SELECT count(*) FROM job_failures")) == 1
        statuses = await connection.execute(text("SELECT id, status FROM jobs"))
        assert dict(tuple(row) for row in statuses) == {job.id: "failed", waiting.id: "failed"}
    await upgrade(db_engine)
    assert [f.message for f in await stores.jobs.failures(job.id)] == ["kept"]
    assert (await stores.jobs.query(JobQuery(dead_lettered=True)))[0][0].id == job.id
    with pytest.raises(IntegrityError):
        async with db_engine.begin() as connection:
            await connection.execute(text("UPDATE jobs SET status = 'bogus'"))


# --- Scheduler ------------------------------------------------------------------------------


class Engine:
    def __init__(self, redis, prefix: str, stores: Stores | None = None, **settings) -> None:
        self.settings = QueueSettings(_env_file=None, **({
            "key_prefix": prefix, "read_block_ms": 50, "retry_poll_seconds": 0.05, "cancel_poll_seconds": 0.05,
            "scheduler_poll_seconds": 0.05, "worker_heartbeat_seconds": 0.05, "worker_stale_after_seconds": 1,
            "worker_shutdown_timeout_seconds": 1} | settings))
        self.broker = StreamBroker(redis, self.settings)
        if stores is None:
            jobs = InMemoryJobStore()
            stores = Stores(jobs, InMemoryScheduleStore(jobs))
        self.store, self.schedules = stores.jobs, stores.schedules
        self.tasks = _registry()
        self.manager = QueueManager(self.broker, self.store, self.tasks)
        self.now = datetime.now(UTC)
        self.scheduler = self.new_scheduler("s1")
        self.runner = JobRunner(self.broker, self.store, self.tasks, name="w1", block_ms=10)
        self.inspector = QueueInspector(self.broker)

    def new_scheduler(self, name: str) -> Scheduler:
        return Scheduler(self.manager, self.schedules, name=name, clock=lambda: self.now)

    async def length(self, priority: str = "normal") -> int:
        return (await self.inspector.stats("default", priority)).length

    async def status(self, job: Job) -> JobStatus:
        return (await self.store.get(job.id)).status

    async def until(self, job: Job, *statuses: JobStatus) -> Job:
        for _ in range(300):
            current = await self.store.get(job.id)
            if current.status in statuses:
                return current
            await asyncio.sleep(0.02)
        pytest.fail(f"job stayed {current.status}")


@pytest.fixture
async def make_engine(redis):
    prefix = f"qksched:{uuid.uuid4().hex[:8]}"
    yield lambda *args, **settings: Engine(redis, prefix, *args, **settings)
    if keys := [key async for key in redis.scan_iter(match=f"{prefix}:*")]:
        await redis.delete(*keys)


@pytest.fixture
def engine(make_engine) -> Engine:
    return make_engine()


async def test_a_delayed_job_runs_when_its_time_comes(engine) -> None:
    job = await engine.manager.submit("work", run_at=engine.now + HOUR, priority="high")
    assert job.status is JobStatus.SCHEDULED and await engine.length("high") == 0
    await engine.scheduler.tick()
    assert await engine.status(job) is JobStatus.SCHEDULED  # not yet
    engine.now += HOUR
    await engine.scheduler.tick()
    assert await engine.status(job) is JobStatus.PENDING and await engine.length("high") == 1
    await engine.scheduler.tick()  # nothing happens twice
    assert await engine.length("high") == 1
    await engine.runner.run_once()
    assert await engine.status(job) is JobStatus.COMPLETED
    assert [k async for k in engine.broker.redis.scan_iter(match=f"{engine.settings.key_prefix}:*published*")] == []


async def test_run_times_are_checked(engine) -> None:
    now = datetime.now(UTC)
    for moment in (now - HOUR, now + 400 * DAY):
        with pytest.raises(InvalidRunTime):
            await engine.manager.submit("work", run_at=moment)
    assert (await engine.manager.submit("work", run_at=now - timedelta(seconds=5))).status is JobStatus.PENDING


async def test_a_crash_after_publishing_does_not_queue_the_job_twice(engine, monkeypatch) -> None:
    """The scheduler published the message but died before the database commit."""
    job = await engine.manager.submit("work", run_at=engine.now + MINUTE)
    engine.now += MINUTE
    real = engine.store.promote_scheduled

    async def dies(now, limit, publish, blocked=()):
        assert await publish(await engine.store.get(job.id))
        raise OSError("killed")

    monkeypatch.setattr(engine.store, "promote_scheduled", dies)
    with pytest.raises(OSError):
        await engine.scheduler.promote()
    assert await engine.status(job) is JobStatus.SCHEDULED and await engine.length() == 1
    monkeypatch.setattr(engine.store, "promote_scheduled", real)
    assert await engine.new_scheduler("s2").promote() == 1  # another scheduler takes over
    assert await engine.status(job) is JobStatus.PENDING and await engine.length() == 1


async def test_a_published_job_may_run_before_its_status_is_updated(engine) -> None:
    job = await engine.manager.submit("work", run_at=engine.now + MINUTE)
    await engine.broker.publish_once(engine.manager.message(job))
    await engine.runner.run_once()
    assert await engine.status(job) is JobStatus.COMPLETED
    engine.now += MINUTE
    assert await engine.scheduler.promote() == 0


async def test_a_full_lane_delays_only_its_own_jobs(make_engine) -> None:
    engine = make_engine(max_length=2)
    run_at = engine.now + MINUTE
    normal = [await engine.manager.submit("work", run_at=run_at) for _ in range(4)]
    high = await engine.manager.submit("work", run_at=run_at + timedelta(seconds=1), priority="high")
    engine.now += 2 * MINUTE
    assert await engine.scheduler.promote() == 3
    assert await engine.status(high) is JobStatus.PENDING
    assert Counter([(await engine.status(j)).value for j in normal]) == {"pending": 2, "scheduled": 2}
    while await engine.runner.run_once():
        pass
    assert await engine.scheduler.promote() == 2  # room again


async def test_a_job_that_no_longer_fits_is_dead_lettered(engine) -> None:
    job = await engine.manager.submit("work", {"text": "x" * 500}, run_at=engine.now + MINUTE)
    engine.settings.max_message_bytes = 300
    engine.now += MINUTE
    assert await engine.scheduler.promote() == 0
    dead = await engine.store.get(job.id)
    assert dead.status is JobStatus.FAILED and dead.dead_lettered_at and dead.error["type"] == "enqueue_failed"


async def test_recurring_jobs_flow_through_to_the_worker(engine) -> None:
    manager = ScheduleManager(engine.schedules, engine.manager)
    schedule = await manager.create(
        name="tick", task="work", payload={"n": 7}, owner_id=None, caller_roles=None, interval_seconds=60)
    for _ in range(3):
        engine.now += timedelta(seconds=61)
        await engine.scheduler.tick()
        await engine.runner.run_once()
    jobs, _ = await engine.store.query(JobQuery(schedule_id=schedule.id))
    assert [j.status for j in jobs] == [JobStatus.COMPLETED] * 3 and jobs[0].payload == {"n": 7}
    assert len({j.scheduled_for for j in jobs}) == 3


async def test_the_process_loop_survives_outages_and_reports_itself(engine, monkeypatch) -> None:
    job = await engine.manager.submit("work", run_at=engine.now + MINUTE)
    engine.now += MINUTE
    real, calls = engine.broker.publish_once, 0

    async def flaky(message):
        nonlocal calls
        calls += 1
        if calls < 3:
            raise RedisConnectionError("refused")
        return await real(message)

    monkeypatch.setattr(engine.broker, "publish_once", flaky)
    running = asyncio.create_task(engine.scheduler.run())
    await engine.until(job, JobStatus.PENDING)
    registry = SchedulerRegistry(engine.broker.redis, engine.settings)
    for _ in range(100):
        if found := await registry.running():
            break
        await asyncio.sleep(0.02)
    assert (found[0].id, found[0].promoted) == ("s1", 1)
    engine.scheduler.request_stop()
    await asyncio.wait_for(running, 5)
    assert await registry.running() == []


@pytest.mark.postgres
@pytest.mark.redis
async def test_several_schedulers_share_the_work_without_duplicates(pg_engine) -> None:
    """Real row locks: 4 schedulers, 250 due jobs and 20 due schedules, everything exactly once."""
    from redis.asyncio import Redis

    from conftest import REAL_REDIS, REAL_REDIS_URL

    if not REAL_REDIS:
        pytest.skip("needs a real Redis")
    redis = Redis.from_url(REAL_REDIS_URL)
    engine = Engine(redis, f"qksched:{uuid.uuid4().hex[:8]}", await _sql_stores(pg_engine))
    try:
        for _ in range(250):
            await engine.manager.submit("work", run_at=engine.now + MINUTE)
        for n in range(20):
            await engine.schedules.create(_schedule(
                name=f"s{n}", cron=None, interval_seconds=60, created_at=engine.now, next_run_at=engine.now + MINUTE))
        engine.now += MINUTE
        schedulers = [engine.new_scheduler(f"s{n}") for n in range(4)]
        await asyncio.gather(*(s.tick() for s in schedulers))
        await schedulers[0].tick()  # rows another scheduler had locked at the time
        assert sum(s.fired for s in schedulers) == 20 and sum(s.promoted for s in schedulers) == 270
        messages = await engine.inspector.peek("default", 500)
        assert len(messages) == len({m.message.id for m in messages}) == 270
        assert (await engine.store.stats()).by_status["pending"] == 270
    finally:
        await redis.delete(*[key async for key in redis.scan_iter(match=f"{engine.settings.key_prefix}:*")])
        await redis.aclose()


# --- Cancelling running jobs ----------------------------------------------------------------


@pytest.fixture
async def worker(engine):
    worker = Worker(engine.broker, engine.store, engine.tasks, WorkerRegistry(engine.broker.redis, engine.settings),
                    name="w1", concurrency=2)
    running = asyncio.create_task(worker.run())
    yield worker
    worker.request_stop("test")
    await running


async def test_waiting_jobs_are_cancelled_at_once_and_never_run(engine) -> None:
    ran = []
    engine.tasks.register("noted", lambda payload: ran.append(payload))
    pending = await engine.manager.submit("noted")
    scheduled = await engine.manager.submit("noted", run_at=engine.now + MINUTE)
    for job in (pending, scheduled, pending):  # cancelling twice is fine
        assert (await engine.manager.cancel(job.id)).status is JobStatus.CANCELLED
    engine.now += MINUTE
    await engine.scheduler.tick()
    while await engine.runner.run_once():
        pass
    assert ran == [] and await engine.length() == 0  # the message was skipped and acknowledged
    done = await engine.manager.submit("work")
    await engine.runner.run_once()
    with pytest.raises(NotCancellable):
        await engine.manager.cancel(done.id)
    assert await engine.manager.cancel(new_job_id()) is None


async def test_a_running_async_task_is_stopped_and_may_clean_up(engine, worker) -> None:
    cleaned = asyncio.Event()

    async def slow(payload) -> None:
        try:
            await asyncio.sleep(60)
        finally:
            cleaned.set()

    engine.tasks.register("slow", slow)
    job, other = await engine.manager.submit("slow"), await engine.manager.submit("work")
    await engine.until(job, JobStatus.RUNNING)
    assert (await engine.manager.cancel(job.id)).status is JobStatus.RUNNING  # asked, not yet done
    cancelled = await engine.until(job, JobStatus.CANCELLED)
    assert cleaned.is_set() and cancelled.finished_at and cancelled.failures == 0
    await engine.until(other, JobStatus.COMPLETED)
    assert worker.info().cancelled == 1 and (await engine.inspector.pending("default")) == []


async def test_sync_tasks_stop_only_if_they_cooperate(engine, worker) -> None:
    release = threading.Event()

    def polite(payload, ctx) -> None:
        while not release.wait(0.01):
            ctx.raise_if_cancelled()

    def stubborn(payload, ctx) -> bool:
        release.wait(5)
        return ctx.cancel_requested

    engine.tasks.register("polite", polite)
    engine.tasks.register("stubborn", stubborn)
    polite_job, stubborn_job = await engine.manager.submit("polite"), await engine.manager.submit("stubborn")
    for job in (polite_job, stubborn_job):
        await engine.until(job, JobStatus.RUNNING)
        await engine.manager.cancel(job.id)
    await engine.until(polite_job, JobStatus.CANCELLED)
    release.set()
    finished = await engine.until(stubborn_job, JobStatus.COMPLETED)  # it did the work: the record says so
    assert finished.result is True and finished.cancel_requested_at is not None


async def test_a_cancelled_job_is_not_retried(engine) -> None:
    async def fails(payload, ctx) -> None:
        await engine.manager.cancel(ctx.job_id)
        raise ConnectionError("down")

    engine.tasks.register("fails", fails, retry=RetryPolicy(max_attempts=5, base_seconds=0))
    job = await engine.manager.submit("fails")
    await engine.runner.run_once()
    assert await engine.status(job) is JobStatus.CANCELLED
    assert (await engine.inspector.stats("default")).delayed == 0


async def test_a_job_whose_worker_died_is_cancelled_on_redelivery(engine) -> None:
    job = await engine.manager.submit("work")
    await engine.broker.ensure_groups("default")
    await engine.broker.read_new("default", "w1", count=1, block_ms=None)
    await engine.store.mark_running(job.id, "w1", engine.now)  # ...and the worker dies here
    await engine.manager.cancel(job.id)
    assert await engine.status(job) is JobStatus.RUNNING
    await engine.runner.consumer.recover_pending()
    after = await engine.store.get(job.id)
    assert (after.status, after.attempts) == (JobStatus.CANCELLED, 1) and await engine.length() == 0


async def test_a_task_that_cancels_itself_has_failed(engine) -> None:
    async def odd(payload) -> None:
        raise asyncio.CancelledError

    engine.tasks.register("odd", odd, retry=RetryPolicy(max_attempts=1))
    job = await engine.manager.submit("odd")
    await engine.runner.run_once()
    failed = await engine.store.get(job.id)
    assert (failed.status, failed.error["type"]) == (JobStatus.FAILED, "CancelledError")


# --- Sharing workers between priorities -----------------------------------------------------


def test_busy_lanes_share_by_weight_whatever_the_batch_size() -> None:
    for batch in (1, 5):
        lanes, served = LaneScheduler(("high", "normal", "low"), {"high": 8, "normal": 3, "low": 1}), Counter()
        for _ in range(2400):
            lane = lanes.order()[0]
            lanes.served(lane, batch)
            served[lane] += batch
        total = served.total()
        assert [round(served[p] / total * 12, 1) for p in ("high", "normal", "low")] == [8, 3, 1]


def test_an_idle_lane_saves_no_turns() -> None:
    lanes = LaneScheduler(("high", "normal", "low"), {"high": 8, "normal": 3, "low": 1})
    for _ in range(1000):  # only high has work; the lanes tried before it were empty
        order = lanes.order()
        lanes.served("high", 1, order[: order.index("high")])
    first = []
    for _ in range(12):  # now all are busy: normal may not take 300 turns in a row
        first.append(lanes.order()[0])
        lanes.served(first[-1], 1)
    assert first.count("high") >= 6 and "low" in first


async def _backlog(engine: Engine) -> list[str]:
    for priority in ("low", "high"):
        for _ in range(20):
            await engine.manager.submit("work", priority=priority)
    runner = JobRunner(engine.broker, engine.store, engine.tasks, name="w1", block_ms=10)
    order = []
    for _ in range(20):
        [entry] = await runner.consumer.fetch(count=1, block_ms=10)
        order.append(entry.priority)
        await runner.consumer.process(entry)
    return order


async def test_low_priority_work_is_slow_but_not_starved(engine) -> None:
    await engine.broker.ensure_groups("default")
    order = await _backlog(engine)
    assert order[0] == "high" and order.count("low") == 2  # 1 in 9


async def test_strict_priority_is_available(make_engine) -> None:
    engine = make_engine(priority_policy="strict")
    await engine.broker.ensure_groups("default")
    assert await _backlog(engine) == ["high"] * 20


def test_weights_are_validated() -> None:
    for weights in ({"high": 1}, {"high": 0, "normal": 1, "low": 1}, {"high": 1, "normal": 1, "low": 1, "x": 1}):
        with pytest.raises(ValueError):
            QueueSettings(_env_file=None, priority_weights=weights)
