"""Job engine (Brick 11): ids, registry, queue manager and runner lifecycle.

Runs against fakeredis and, when reachable, a real Redis (the `redis` fixture),
with the in-memory job store. The SQL store has its own contract tests.
"""

import asyncio
import time
import uuid
from datetime import UTC, datetime

import pytest
from pydantic import BaseModel, Field, ValidationError

from core.request_context import bind_request_context, current_correlation_id
from job_queue.broker import StreamBroker
from job_queue.config import QueueSettings
from job_queue.ids import job_id_time_ms, new_job_id
from job_queue.inspection import QueueInspector
from job_queue.jobs import JobError, JobStatus
from job_queue.manager import EnqueueFailed, QueueManager, QueueNotConfigured, TaskNotAllowed
from job_queue.messages import Message, MessageTooLarge
from job_queue.registry import DuplicateTaskError, JobContext, TaskRegistry, UnknownTaskError
from job_queue.runner import JobRunner
from job_queue.store import InMemoryJobStore

# --- Ids --------------------------------------------------------------------------------------


def test_job_ids_are_uuid7_and_time_ordered() -> None:
    first = new_job_id(now_ms=1_700_000_000_000)
    later = new_job_id(now_ms=1_700_000_000_001)
    parsed = uuid.UUID(hex=first)
    assert parsed.version == 7 and parsed.variant == uuid.RFC_4122 and len(first) == 32
    assert first < later  # string order is time order
    assert job_id_time_ms(first) == 1_700_000_000_000
    assert len({new_job_id() for _ in range(10_000)}) == 10_000


# --- Registry ---------------------------------------------------------------------------------


class Greeting(BaseModel):
    name: str = Field(min_length=1, max_length=20)


def _registry() -> TaskRegistry:
    registry = TaskRegistry()

    @registry.task("greet", payload=Greeting)
    async def greet(payload: Greeting, ctx: JobContext) -> dict:
        """Say hello."""
        return {"hello": payload.name, "attempt": ctx.attempt, "correlation": current_correlation_id()}

    @registry.task("boom")
    async def boom(payload) -> None:
        raise ValueError("token=SECRET123 went wrong")

    @registry.task("slow", timeout_seconds=0.05)
    async def slow(payload) -> None:
        await asyncio.sleep(5)

    @registry.task("own_timeout")
    async def own_timeout(payload) -> None:
        raise TimeoutError("upstream API timed out")

    @registry.task("blocking")
    def blocking(payload) -> dict:  # sync: must run in a thread
        time.sleep(0.2)
        return {"thread": True}

    @registry.task("weird_result")
    async def weird_result(payload) -> object:
        return object()

    @registry.task("huge_result")
    async def huge_result(payload) -> str:
        return "x" * 100_000

    @registry.task("admin.purge", roles=["admin"], priority="high")
    async def purge(payload) -> None:
        return None

    @registry.task("elsewhere", queue="not-configured")
    async def elsewhere(payload) -> None:
        return None

    return registry


def test_registry_records_task_definitions() -> None:
    registry = _registry()
    greet = registry.get("greet")
    assert greet.wants_context and greet.is_async and greet.description == "Say hello."
    assert greet.schema()["properties"]["name"]["maxLength"] == 20
    assert not registry.get("blocking").is_async
    assert registry.get("admin.purge").roles == {"admin"} and registry.get("admin.purge").priority == "high"
    assert registry.get("boom").validate_payload({"anything": 1})  # no model: any object
    with pytest.raises(UnknownTaskError):
        registry.get("nope")


@pytest.mark.parametrize(
    ("name", "func", "options", "error"),
    [
        ("Bad Name", lambda p: None, {}, ValueError),
        ("greet", lambda p: None, {}, DuplicateTaskError),
        ("no_args", lambda: None, {}, TypeError),
        ("too_many", lambda a, b, c: None, {}, TypeError),
        ("bad_priority", lambda p: None, {"priority": "urgent"}, ValueError),
        ("bad_timeout", lambda p: None, {"timeout_seconds": 0}, ValueError),
    ],
)
def test_registry_rejects_bad_definitions(name, func, options, error) -> None:
    with pytest.raises(error):
        _registry().register(name, func, **options)


# --- Manager and runner -----------------------------------------------------------------------


@pytest.fixture
async def engine(redis):
    prefix = f"qkjobs:{uuid.uuid4().hex[:8]}"
    settings = QueueSettings(_env_file=None, key_prefix=prefix, max_result_bytes=1000, default_max_attempts=1)
    broker = StreamBroker(redis, settings)
    store = InMemoryJobStore()
    registry = _registry()
    manager = QueueManager(broker, store, registry)
    runner = JobRunner(broker, store, registry, name="w1", block_ms=10)
    yield manager, runner, store, broker
    keys = [key async for key in redis.scan_iter(match=f"{prefix}:*")]
    if keys:
        await redis.delete(*keys)


async def _drain(runner: JobRunner) -> None:
    while await runner.run_once():
        pass


async def test_a_job_moves_from_pending_to_completed(engine) -> None:
    manager, runner, store, broker = engine
    with bind_request_context("r" * 32, "signup-1"):
        job = await manager.submit("greet", {"name": "dana"}, submitted_by=uuid.uuid4())
    assert job.status is JobStatus.PENDING and job.correlation_id == "signup-1"
    assert (await QueueInspector(broker).stats("default")).length == 1

    await _drain(runner)
    done = await store.get(job.id)
    assert done.status is JobStatus.COMPLETED and done.attempts == 1 and done.worker == "w1"
    assert done.result == {"hello": "dana", "attempt": 1, "correlation": "signup-1"}
    assert done.started_at <= done.finished_at and done.duration_ms is not None
    assert (await QueueInspector(broker).stats("default")).length == 0  # acknowledged


async def test_payloads_are_validated_and_normalised_before_anything_is_stored(engine) -> None:
    manager, _, store, _ = engine
    with pytest.raises(ValidationError):
        await manager.submit("greet", {"name": ""})
    with pytest.raises(UnknownTaskError):
        await manager.submit("nope", {})
    assert (await store.query(_all()))[0] == []


def _all():
    from job_queue.store import JobQuery
    return JobQuery(limit=100)


async def test_task_roles_are_enforced(engine) -> None:
    manager = engine[0]
    with pytest.raises(TaskNotAllowed):
        await manager.submit("admin.purge", caller_roles={"user"})
    assert (await manager.submit("admin.purge", caller_roles={"admin", "user"})).priority == "high"
    assert await manager.submit("admin.purge")  # trusted callers (CLI) skip the check


async def test_priority_selects_the_lane(engine) -> None:
    manager, runner, store, broker = engine
    low = await manager.submit("greet", {"name": "later"}, priority="low")
    normal = await manager.submit("greet", {"name": "normal"})
    high = await manager.submit("greet", {"name": "first"}, priority="high")
    inspector = QueueInspector(broker)
    assert [(await inspector.stats("default", p)).length for p in ("high", "normal", "low")] == [1, 1, 1]
    await _drain(runner)
    finished = sorted([await store.get(j.id) for j in (low, normal, high)], key=lambda j: j.started_at)
    assert [j.payload["name"] for j in finished] == ["first", "normal", "later"]


async def test_misconfigured_and_oversized_jobs_leave_no_record(engine) -> None:
    manager, _, store, _ = engine
    with pytest.raises(QueueNotConfigured):
        await manager.submit("elsewhere")
    manager.broker.settings.max_message_bytes = 300
    with pytest.raises(MessageTooLarge):
        await manager.submit("greet", {"name": "x" * 20}, correlation_id="c" * 128)
    assert (await store.query(_all()))[0] == []


async def test_a_job_that_cannot_be_queued_is_marked_failed(engine, monkeypatch) -> None:
    manager, _, store, broker = engine

    async def redis_down(message):
        from redis.exceptions import ConnectionError as RedisConnectionError
        raise RedisConnectionError("refused")

    monkeypatch.setattr(broker, "publish", redis_down)
    with pytest.raises(EnqueueFailed) as caught:
        await manager.submit("greet", {"name": "dana"})
    job = await store.get(caught.value.job.id)
    assert job.status is JobStatus.FAILED and job.error["type"] == "enqueue_failed"


@pytest.mark.parametrize(
    ("task", "error_type", "message_part"),
    [
        ("boom", "ValueError", "went wrong"),
        ("slow", "TimeoutError", "0.05s timeout"),
        ("own_timeout", "TimeoutError", "upstream API timed out"),
    ],
)
async def test_failures_are_recorded(engine, task, error_type, message_part) -> None:
    manager, runner, store, _ = engine
    job = await manager.submit(task)
    await _drain(runner)
    failed = await store.get(job.id)
    assert failed.status is JobStatus.FAILED and failed.error["type"] == error_type
    assert message_part in failed.error["message"]
    assert "SECRET123" not in str(failed.error)  # credentials masked in message and traceback


async def test_unrunnable_jobs_fail_without_running(engine) -> None:
    manager, runner, store, _ = engine
    unknown = await manager.submit("greet", {"name": "a"})
    runner.registry = TaskRegistry()  # a worker deployed without this task
    await _drain(runner)
    assert (await store.get(unknown.id)).error["type"] == "unknown_task"

    runner.registry = _registry()
    bad = await manager.submit("greet", {"name": "b"})
    store._jobs[bad.id] = store._jobs[bad.id].evolve(payload={"name": ""})  # e.g. the model got stricter
    await _drain(runner)
    failed = await store.get(bad.id)
    assert failed.error["type"] == "invalid_payload" and failed.attempts == 0


async def test_sync_tasks_run_in_a_thread_without_blocking_the_loop(engine) -> None:
    manager, runner, store, _ = engine
    job = await manager.submit("blocking")
    ticks = 0

    async def ticker() -> None:
        nonlocal ticks
        while True:
            await asyncio.sleep(0.01)
            ticks += 1

    task = asyncio.create_task(ticker())
    await _drain(runner)
    task.cancel()
    assert (await store.get(job.id)).result == {"thread": True}
    assert ticks >= 5  # the loop kept running during the 0.2 s blocking call


async def test_results_that_cant_be_stored_dont_change_the_outcome(engine) -> None:
    manager, runner, store, _ = engine
    weird = await manager.submit("weird_result")
    huge = await manager.submit("huge_result")
    await _drain(runner)
    for job_id in (weird.id, huge.id):
        job = await store.get(job_id)
        assert job.status is JobStatus.COMPLETED and "_omitted" in job.result


async def test_a_duplicate_delivery_of_a_finished_job_is_skipped(engine) -> None:
    manager, runner, store, broker = engine
    job = await manager.submit("greet", {"name": "once"})
    await _drain(runner)
    # The same message again, as if the worker had crashed before acknowledging.
    await broker.publish(Message.new("greet", {"name": "once"}, queue="default", message_id=job.id))
    await _drain(runner)
    assert runner.stats.duplicates == 1 and (await store.get(job.id)).attempts == 1


async def test_messages_without_a_job_record_are_quarantined(engine) -> None:
    manager, runner, store, broker = engine
    await broker.publish(Message.new("greet", {"name": "raw"}, queue="default"))
    await _drain(runner)
    [entry] = await QueueInspector(broker).malformed("default")
    assert entry.reason == "unknown_job"


async def test_a_job_interrupted_mid_run_restarts_on_redelivery(engine) -> None:
    manager, runner, store, broker = engine
    job = await manager.submit("slow")
    store_job = await store.get(job.id)
    # Simulate a worker that marked it running, received the message, then died.
    await store.mark_running(job.id, "dead-worker", datetime.now(UTC))
    await broker.ensure_groups("default")
    await broker.read_new("default", "w1", count=1, block_ms=None)  # delivered to w1, never acknowledged
    runner.registry.get("slow")  # sanity
    fast = TaskRegistry()

    @fast.task("slow")
    async def quick(payload) -> str:
        return "done this time"

    runner.registry = fast
    await runner.consumer.start()
    await runner.consumer.recover_pending()  # w1 restarts and resumes its pending message
    restarted = await store.get(job.id)
    assert store_job.status is JobStatus.PENDING
    assert (restarted.status, restarted.attempts, restarted.worker, restarted.result) == (
        JobStatus.COMPLETED, 2, "w1", "done this time")


async def test_shutdown_mid_task_leaves_the_job_running_and_its_message_pending(engine) -> None:
    manager, runner, store, broker = engine
    blocker = asyncio.Event()
    registry = TaskRegistry()

    @registry.task("wait")
    async def wait(payload) -> None:
        blocker.set()
        await asyncio.sleep(30)

    manager.registry = runner.registry = registry
    job = await manager.submit("wait")
    poll = asyncio.create_task(runner.run_once(block_ms=1000))
    await blocker.wait()
    poll.cancel()
    with pytest.raises(asyncio.CancelledError):
        await poll
    assert (await store.get(job.id)).status is JobStatus.RUNNING
    [pending] = await QueueInspector(broker).pending("default")
    assert pending.consumer == "w1"


async def test_a_database_outage_leaves_the_message_for_redelivery(engine, monkeypatch) -> None:
    manager, runner, store, broker = engine
    job = await manager.submit("greet", {"name": "dana"})

    async def db_down(*args, **kwargs):
        raise ConnectionError("database unavailable")

    monkeypatch.setattr(store, "mark_completed", db_down)
    await _drain(runner)
    assert (await store.get(job.id)).status is JobStatus.RUNNING  # outcome not recorded...
    assert len(await QueueInspector(broker).pending("default")) == 1  # ...so not acknowledged either


async def test_stats_count_jobs_by_status_and_task(engine) -> None:
    manager, runner, _, _ = engine
    await manager.submit("greet", {"name": "a"})
    await manager.submit("boom")
    await manager.submit("greet", {"name": "b"}, priority="low")
    await _drain(runner)
    await manager.submit("greet", {"name": "c"})
    stats = await manager.stats()
    assert stats.by_status == {
        "scheduled": 0, "pending": 1, "running": 0, "retrying": 0, "completed": 2, "failed": 1, "cancelled": 0}
    assert {(c.task, c.completed, c.failed, c.pending) for c in stats.by_task} == {("boom", 0, 1, 0), ("greet", 2, 0, 1)}


def test_job_error_shape() -> None:
    assert JobError("ValueError", "bad").as_dict() == {"type": "ValueError", "message": "bad", "traceback": None,
                                                           "kind": "permanent"}
