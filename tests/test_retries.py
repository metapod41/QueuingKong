"""Retries and the dead-letter queue (Brick 13).

Policy units; delayed scheduling, runner and worker behaviour on fakeredis and
real Redis; the store contract on in-memory, SQLite and PostgreSQL.
"""

import asyncio
import uuid
from datetime import UTC, datetime, timedelta

import pytest
from pydantic import BaseModel, ValidationError
from redis.exceptions import ConnectionError as RedisConnectionError
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError

from conftest import migrated_engine
from database.engine import create_session_factory
from database.migrate import downgrade, upgrade
from job_queue.broker import StreamBroker
from job_queue.config import QueueSettings
from job_queue.ids import new_job_id
from job_queue.inspection import QueueInspector
from job_queue.jobs import Job, JobError, JobStatus
from job_queue.manager import EnqueueFailed, NotRequeueable, QueueManager
from job_queue.messages import Message
from job_queue.registry import TaskRegistry
from job_queue.retry import NO_RETRY, PermanentError, RetryableError, RetryPolicy
from job_queue.runner import JobRunner
from job_queue.store import InMemoryJobStore, JobQuery, SqlJobStore
from job_queue.worker import Worker
from job_queue.workers import WorkerRegistry

T0 = datetime(2026, 12, 14, 9, 0, tzinfo=UTC)

# --- Policy -------------------------------------------------------------------------------


def test_backoff_grows_exponentially_to_a_cap() -> None:
    policy = RetryPolicy(base_seconds=2, factor=2, max_seconds=30, jitter=False)
    assert [policy.delay(n) for n in range(1, 7)] == [2, 4, 8, 16, 30, 30]
    assert policy.delay(5000) == 30  # no overflow


def test_jitter_keeps_at_least_half_the_delay() -> None:
    policy = RetryPolicy(base_seconds=8, max_seconds=100)
    assert policy.delay(1, rng=lambda: 0.0) == 4 and policy.delay(1, rng=lambda: 1.0) == 8


def test_retry_after_overrides_the_backoff() -> None:
    policy = RetryPolicy(base_seconds=2)
    assert policy.delay(1, RetryableError("busy", retry_after=42)) == 42
    assert policy.delay(1, RetryableError(retry_after=-5)) == 0
    assert policy.delay(1, RetryableError(retry_after=1e9)) == 86_400


@pytest.mark.parametrize(
    ("exc", "policy", "kind"),
    [
        (ConnectionError(), RetryPolicy(), "transient"),
        (TimeoutError(), RetryPolicy(), "transient"),
        (RuntimeError("unknown"), RetryPolicy(), "transient"),
        (ValueError(), RetryPolicy(), "permanent"),
        (KeyError("x"), RetryPolicy(), "permanent"),
        (PermanentError(), RetryPolicy(retry_on=(Exception,)), "permanent"),  # the task's word is final
        (RetryableError(), RetryPolicy(give_up_on=(Exception,)), "transient"),
        (ValueError(), RetryPolicy(retry_on=(ValueError,)), "transient"),
        (TimeoutError(), RetryPolicy(give_up_on=(TimeoutError,)), "permanent"),
    ],
)
def test_failure_classification(exc, policy, kind) -> None:
    assert policy.classify(exc) == kind


@pytest.mark.parametrize("options", [{"max_attempts": 0}, {"base_seconds": -1}, {"factor": 0.5},
                                     {"base_seconds": 10, "max_seconds": 5}])
def test_invalid_policies_are_rejected(options) -> None:
    with pytest.raises(ValueError):
        RetryPolicy(**options)


# --- Engine -------------------------------------------------------------------------------


class Amount(BaseModel):
    amount: int


class Script:
    """What the task does on each call: an exception to raise, or a value to return."""

    def __init__(self) -> None:
        self.steps: list = []
        self.attempts: list[int] = []


def _tasks(script: Script) -> TaskRegistry:
    registry = TaskRegistry()

    async def run(payload, ctx):
        script.attempts.append(ctx.attempt)
        step = script.steps.pop(0) if script.steps else "ok"
        if isinstance(step, BaseException):
            raise step
        return step

    quick = RetryPolicy(max_attempts=3, base_seconds=0.02, max_seconds=0.02, jitter=False)
    registry.register("work", run, retry=quick)
    registry.register("slow_retry", run, retry=RetryPolicy(max_attempts=3, base_seconds=60, jitter=False))
    registry.register("once", run, retry=NO_RETRY)
    registry.register("charge", run, payload=Amount, retry=NO_RETRY)
    registry.register("defaults", run)
    return registry


class Engine:
    def __init__(self, redis, prefix: str) -> None:
        self.settings = QueueSettings(
            _env_file=None, key_prefix=prefix, read_block_ms=50, retry_poll_seconds=0.05, max_interruptions=2,
            worker_heartbeat_seconds=0.05, worker_stale_after_seconds=1, worker_shutdown_timeout_seconds=1,
        )
        self.broker = StreamBroker(redis, self.settings)
        self.store = InMemoryJobStore()
        self.script = Script()
        self.tasks = _tasks(self.script)
        self.manager = QueueManager(self.broker, self.store, self.tasks)
        self.runner = JobRunner(self.broker, self.store, self.tasks, name="w1", block_ms=10)
        self.inspector = QueueInspector(self.broker)

    async def drain(self) -> None:
        """Run everything due, including due retries."""
        await self.broker.promote_due("default")
        while await self.runner.run_once():
            pass

    async def drain_retries(self, rounds: int = 4) -> None:
        for _ in range(rounds):
            await self.drain()
            await asyncio.sleep(0.04)


@pytest.fixture
async def engine(redis):
    prefix = f"qkretry:{uuid.uuid4().hex[:8]}"
    yield Engine(redis, prefix)
    if keys := [key async for key in redis.scan_iter(match=f"{prefix}:*")]:
        await redis.delete(*keys)


async def test_a_transient_failure_is_retried_until_it_succeeds(engine) -> None:
    engine.script.steps = [ConnectionError("down"), RetryableError("busy", retry_after=0.02), "done"]
    job = await engine.manager.submit("work")
    await engine.drain_retries()
    done = await engine.store.get(job.id)
    assert (done.status, done.result, done.attempts, done.failures) == (JobStatus.COMPLETED, "done", 3, 2)
    assert done.error is None and done.next_attempt_at is None and engine.script.attempts == [1, 2, 3]
    history = await engine.manager.failures(job.id)
    assert [(f.attempt, f.type, f.kind, f.worker) for f in history] == [
        (1, "ConnectionError", "transient", "w1"), (2, "RetryableError", "transient", "w1")]
    assert all(f.retry_at is not None for f in history)
    stats = await engine.inspector.stats("default")
    assert (stats.length, stats.pending, stats.delayed) == (0, 0, 0)


async def test_a_waiting_retry_is_visible_and_not_run_early(engine) -> None:
    engine.script.steps = [ConnectionError("down")]
    job = await engine.manager.submit("slow_retry", priority="high")
    await engine.drain()
    await engine.drain()  # nothing is due
    waiting = await engine.store.get(job.id)
    assert (waiting.status, waiting.attempts, waiting.error["type"]) == (JobStatus.RETRYING, 1, "ConnectionError")
    assert timedelta(seconds=50) < waiting.next_attempt_at - datetime.now(UTC) <= timedelta(seconds=60)
    stats = await engine.inspector.stats("default", "high")
    assert (stats.length, stats.delayed) == (0, 1)  # out of the stream: it blocks nobody
    [delayed] = await engine.inspector.delayed("default")
    assert (delayed.message.id, delayed.priority, delayed.message.retry) == (job.id, "high", 1)


async def test_exhausted_attempts_go_to_the_dead_letter_queue(engine) -> None:
    engine.script.steps = [ConnectionError(str(n)) for n in range(5)]
    job = await engine.manager.submit("work")
    await engine.drain_retries(6)
    dead = await engine.store.get(job.id)
    assert (dead.status, dead.attempts, dead.failures, dead.error["kind"]) == (JobStatus.FAILED, 3, 3, "transient")
    assert dead.dead_lettered_at is not None and len(engine.script.attempts) == 3
    history = await engine.manager.failures(job.id)
    assert [f.message for f in history] == ["0", "1", "2"] and history[-1].retry_at is None
    assert (engine.runner.stats.retried, engine.runner.stats.failed) == (2, 1)


@pytest.mark.parametrize("error", [ValueError("bad data"), PermanentError("card declined")])
async def test_permanent_failures_are_not_retried(engine, error) -> None:
    engine.script.steps = [error]
    job = await engine.manager.submit("work")
    await engine.drain_retries()
    dead = await engine.store.get(job.id)
    assert (dead.status, dead.attempts, dead.error["kind"]) == (JobStatus.FAILED, 1, "permanent")
    assert dead.dead_lettered_at is not None


async def test_tasks_without_a_policy_use_the_settings(engine) -> None:
    engine.settings.default_max_attempts = 2
    engine.settings.retry_base_seconds = 0.02
    engine.script.steps = [ConnectionError(), ConnectionError()]
    job = await engine.manager.submit("defaults")
    assert job.max_attempts == 2
    await engine.drain_retries()
    assert (await engine.store.get(job.id)).attempts == 2


async def test_errors_and_results_with_nul_characters_are_handled(engine) -> None:
    engine.script.steps = [ValueError("bad\x00byte"), "nul\x00result"]
    failed, odd = await engine.manager.submit("once"), await engine.manager.submit("once")
    await engine.drain()
    assert (await engine.store.get(failed.id)).error["message"] == "badbyte"  # PostgreSQL rejects NUL
    stored = await engine.store.get(odd.id)
    assert stored.status is JobStatus.COMPLETED and "_omitted" in stored.result


# --- Crashes in between -------------------------------------------------------------------


async def test_a_crash_before_scheduling_still_leads_to_exactly_one_retry(engine, monkeypatch) -> None:
    """The failure was recorded but the worker died before Redis heard about the retry."""
    engine.script.steps = [ConnectionError("down"), "done"]
    job = await engine.manager.submit("work")
    real = engine.broker.retry_later

    async def crash(*args):
        raise RedisConnectionError("gone")

    monkeypatch.setattr(engine.broker, "retry_later", crash)
    with pytest.raises(RedisConnectionError):
        await engine.runner.run_once()
    assert (await engine.store.get(job.id)).status is JobStatus.RETRYING
    assert len(await engine.inspector.pending("default")) == 1  # never acknowledged

    monkeypatch.setattr(engine.broker, "retry_later", real)
    await engine.runner.consumer.recover_pending()  # the worker restarts
    assert engine.script.attempts == [1]  # scheduled, not run on the spot
    assert (await engine.inspector.stats("default")).delayed == 1
    await engine.drain_retries()
    assert engine.script.attempts == [1, 2]
    assert (await engine.store.get(job.id)).status is JobStatus.COMPLETED


async def test_scheduling_twice_is_harmless(engine) -> None:
    message = Message.new("work", queue="default")
    await engine.broker.publish(message)
    [entry] = await engine.broker.read_new("default", "w1", count=1, block_ms=None)
    assert await engine.broker.retry_later("default", entry, message, 0) is True
    assert await engine.broker.retry_later("default", entry, message, 0) is False  # no longer pending
    assert (await engine.inspector.stats("default")).delayed == 1


async def test_concurrent_promotion_publishes_each_retry_once(engine) -> None:
    for _ in range(30):
        await engine.broker.publish(Message.new("work", queue="default"))
    for entry in await engine.broker.read_new("default", "w1", count=30, block_ms=None):
        await engine.broker.retry_later("default", entry, Message.new("work", queue="default"), 0)
    moved = await asyncio.gather(*(engine.broker.promote_due("default", limit=7) for _ in range(10)))
    stats = await engine.inspector.stats("default")
    assert sum(moved) == 30 and (stats.length, stats.delayed) == (30, 0)


async def test_retries_return_to_their_priority_lane_even_when_it_is_full(engine) -> None:
    engine.settings.max_length = 1
    message = Message.new("work", {"text": "a|b"}, queue="default", priority="low")
    await engine.broker.publish(message)
    [entry] = await engine.broker.read_new("default", "w1", count=1, block_ms=None, priority="low")
    await engine.broker.retry_later("default", entry, message, 0)
    await engine.broker.publish(Message.new("work", queue="default", priority="low"))  # the lane is full again
    assert await engine.broker.promote_due("default") == 1  # an accepted job is never dropped
    peeked = await engine.inspector.peek("default", priority="low")
    assert len(peeked) == 2 and peeked[1].message == message


async def test_a_job_that_keeps_killing_workers_is_dead_lettered(engine) -> None:
    job = await engine.manager.submit("work")
    for _ in range(3):  # three workers started it and died
        await engine.store.mark_running(job.id, "victim", datetime.now(UTC))
    await engine.drain()
    dead = await engine.store.get(job.id)
    assert (dead.status, dead.error["type"]) == (JobStatus.FAILED, "worker_lost")
    assert engine.script.attempts == [] and dead.dead_lettered_at is not None


async def test_interruptions_do_not_use_up_retries(engine) -> None:
    job = await engine.manager.submit("work")
    await engine.store.mark_running(job.id, "victim", datetime.now(UTC))
    engine.script.steps = [ConnectionError(), ConnectionError(), "ok"]
    await engine.drain_retries()
    done = await engine.store.get(job.id)
    assert (done.status, done.attempts, done.failures) == (JobStatus.COMPLETED, 4, 2)


# --- Manual recovery ----------------------------------------------------------------------


async def _dead_job(engine, task: str = "once", payload: dict | None = None) -> Job:
    engine.script.steps = [RuntimeError("broken")]
    job = await engine.manager.submit(task, payload)
    await engine.drain()
    return await engine.store.get(job.id)


async def test_requeueing_gives_a_job_a_fresh_start(engine) -> None:
    job = await _dead_job(engine)
    requeued = await engine.manager.requeue(job.id)
    assert (requeued.status, requeued.attempts, requeued.failures, requeued.requeues) == (JobStatus.PENDING, 0, 0, 1)
    assert requeued.error is None and requeued.dead_lettered_at is None
    await engine.drain()
    assert (await engine.store.get(job.id)).status is JobStatus.COMPLETED
    assert len(await engine.manager.failures(job.id)) == 1  # the history survives
    with pytest.raises(NotRequeueable):
        await engine.manager.requeue(job.id)  # completed now
    assert await engine.manager.requeue(new_job_id()) is None


async def test_requeueing_with_a_corrected_payload(engine) -> None:
    job = await _dead_job(engine, "charge", {"amount": 1})
    with pytest.raises(ValidationError):
        await engine.manager.requeue(job.id, {"amount": "lots"})
    assert (await engine.store.get(job.id)).dead_lettered_at is not None  # unchanged
    await engine.manager.requeue(job.id, {"amount": 5})
    await engine.drain()
    done = await engine.store.get(job.id)
    assert done.status is JobStatus.COMPLETED and done.payload == {"amount": 5}


async def test_only_one_of_several_simultaneous_requeues_wins(engine) -> None:
    job = await _dead_job(engine)
    results = await asyncio.gather(*(engine.manager.requeue(job.id) for _ in range(5)), return_exceptions=True)
    assert sum(isinstance(r, Job) for r in results) == 1
    assert (await engine.inspector.stats("default")).length == 1


async def test_a_failed_requeue_returns_the_job_to_the_dead_letter_queue(engine, monkeypatch) -> None:
    job = await _dead_job(engine)

    async def down(message):
        raise RedisConnectionError("refused")

    monkeypatch.setattr(engine.broker, "publish", down)
    with pytest.raises(EnqueueFailed):
        await engine.manager.requeue(job.id)
    back = await engine.store.get(job.id)
    assert back.status is JobStatus.FAILED and back.dead_lettered_at is not None
    assert back.error["type"] == "enqueue_failed"


async def test_discarding_removes_a_job_from_the_queue_but_not_its_record(engine) -> None:
    job = await _dead_job(engine)
    assert (await engine.manager.discard(job.id)).status is JobStatus.FAILED
    assert (await engine.store.query(JobQuery(dead_lettered=True)))[0] == []
    assert await engine.manager.discard(job.id) is None


async def test_workers_run_due_retries_by_themselves(engine) -> None:
    worker = Worker(engine.broker, engine.store, engine.tasks, WorkerRegistry(engine.broker.redis, engine.settings),
                    name="w1", concurrency=2)
    running = asyncio.create_task(worker.run())
    engine.script.steps = [ConnectionError(), ConnectionError(), "ok"]
    job = await engine.manager.submit("work")
    try:
        for _ in range(250):
            if (await engine.store.get(job.id)).status.terminal:
                break
            await asyncio.sleep(0.02)
    finally:
        worker.request_stop("test")
        await running
    assert (await engine.store.get(job.id)).status is JobStatus.COMPLETED
    assert (worker.info().retried, worker.info().completed, worker.info().failed) == (2, 1, 0)


# --- Store contract -----------------------------------------------------------------------


@pytest.fixture(params=["memory", "sqlite", pytest.param("postgres", marks=pytest.mark.postgres)])
async def store(request, tmp_path):
    if request.param == "memory":
        yield InMemoryJobStore()
        return
    async with migrated_engine(request.param, tmp_path) as db:
        yield SqlJobStore(create_session_factory(db))


def _job(minute: int, task: str = "work") -> Job:
    return Job(id=new_job_id(now_ms=int((T0 + timedelta(minutes=minute)).timestamp() * 1000)), task=task,
               queue="default", priority="normal", status=JobStatus.PENDING, payload={"n": 1}, created_at=T0,
               max_attempts=3)


async def test_store_retry_cycle(store) -> None:
    job = await store.create(_job(0))
    later = T0 + timedelta(seconds=30)
    assert await store.mark_retrying(job.id, JobError("X", "not running"), T0, later) is None  # illegal from pending
    assert await store.failures(job.id) == []  # and nothing was recorded for it
    await store.mark_running(job.id, "w1", T0)
    waiting = await store.mark_retrying(job.id, JobError("ConnectionError", "down", "tb", "transient"), T0, later)
    assert (waiting.status, waiting.failures, waiting.next_attempt_at) == (JobStatus.RETRYING, 1, later)
    running = await store.mark_running(job.id, "w2", later)
    assert (running.attempts, running.next_attempt_at) == (2, None)
    dead = await store.mark_failed(job.id, JobError("KeyError", "x"), later, dead_letter=True)
    assert (dead.failures, dead.dead_lettered_at, dead.max_attempts) == (2, later, 3)
    first, second = await store.failures(job.id)
    assert (first.attempt, first.worker, first.kind, first.traceback, first.retry_at) == (
        1, "w1", "transient", "tb", later)
    assert (second.attempt, second.worker, second.type, second.retry_at) == (2, "w2", "KeyError", None)

    fresh = await store.requeue(job.id, {"n": 2}, 5, later)
    assert (fresh.status, fresh.payload, fresh.attempts, fresh.max_attempts, fresh.requeues) == (
        JobStatus.PENDING, {"n": 2}, 0, 5, 1)
    assert await store.requeue(job.id, {}, 5, later) is None  # only from failed
    await store.mark_running(job.id, "w1", later)
    await store.mark_failed(job.id, JobError("KeyError", "again"), later)
    assert [f.round for f in await store.failures(job.id)] == [0, 0, 1]


async def test_store_dead_letter_queries(store) -> None:
    errors = [("a", "KeyError"), ("a", "KeyError"), ("a", "TimeoutError"), ("b", "KeyError")]
    jobs = []
    for minute, (task, error) in enumerate(errors):
        job = await store.create(_job(minute, task))
        await store.mark_failed(job.id, JobError(error, "x"), T0 + timedelta(minutes=minute), dead_letter=True)
        jobs.append(job)
    plain = await store.create(_job(9))
    await store.mark_failed(plain.id, JobError("KeyError", "not dead-lettered"), T0)

    async def ids(**query) -> list[str]:
        return [j.id for j in (await store.query(JobQuery(dead_lettered=True, **query)))[0]]

    assert await ids() == [j.id for j in reversed(jobs)]
    assert await ids(task="a", error_type="KeyError") == [jobs[1].id, jobs[0].id]
    groups = [(g.task, g.error_type, g.count, g.oldest, g.newest) for g in await store.dead_letter_groups()]
    assert groups == [
        ("a", "KeyError", 2, T0, T0 + timedelta(minutes=1)),
        ("a", "TimeoutError", 1, T0 + timedelta(minutes=2), T0 + timedelta(minutes=2)),
        ("b", "KeyError", 1, T0 + timedelta(minutes=3), T0 + timedelta(minutes=3)),
    ]
    assert (await store.discard(jobs[0].id, T0)).dead_lettered_at is None
    assert await store.discard(jobs[0].id, T0) is None and await store.discard(plain.id, T0) is None
    assert len(await ids()) == 3


async def test_the_migration_keeps_existing_jobs_and_constraints(db_engine) -> None:
    store = SqlJobStore(create_session_factory(db_engine))
    job = await store.create(_job(0))
    await store.mark_running(job.id, "w", T0)
    await store.mark_retrying(job.id, JobError("X", "y"), T0, T0)
    await downgrade(db_engine, "0003")
    async with db_engine.connect() as connection:
        assert await connection.scalar(text("SELECT status FROM jobs")) == "failed"
    await upgrade(db_engine)
    assert (await store.get(job.id)).max_attempts == 1  # submitted under the old rules
    for column, value in (("status", "bogus"), ("priority", "urgent")):  # the CHECKs survived the rebuild
        with pytest.raises(IntegrityError):
            async with db_engine.begin() as connection:
                await connection.execute(text(f"UPDATE jobs SET {column} = '{value}'"))
