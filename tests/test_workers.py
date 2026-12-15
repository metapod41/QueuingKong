"""Workers (Brick 12): concurrency, capacity, registration, heartbeats, commands, shutdown, health.

In-process workers against fakeredis and, when reachable, a real Redis, with
the in-memory job store and short timings.
"""

import asyncio
import time
import uuid

import pytest
from pydantic import ValidationError

from job_queue.broker import StreamBroker
from job_queue.config import QueueSettings
from job_queue.inspection import QueueInspector
from job_queue.jobs import JobStatus
from job_queue.manager import QueueManager
from job_queue.registry import TaskRegistry
from job_queue.store import InMemoryJobStore, JobQuery
from job_queue.worker import Worker
from job_queue.workers import WorkerInfo, WorkerNameInUse, WorkerRegistry


class Tracker:
    def __init__(self) -> None:
        self.running = 0
        self.peak = 0


def _tasks(tracker: Tracker) -> TaskRegistry:
    registry = TaskRegistry()

    @registry.task("nap")
    async def nap(payload) -> str:
        tracker.running += 1
        tracker.peak = max(tracker.peak, tracker.running)
        try:
            await asyncio.sleep(payload.model_extra.get("seconds", 0.2))
        finally:
            tracker.running -= 1
        return "rested"

    return registry


@pytest.fixture
async def cluster(redis):
    """Shared queue, store and registries; `make_worker` builds workers on them."""
    prefix = f"qkworkers:{uuid.uuid4().hex[:8]}"
    settings = QueueSettings(
        _env_file=None, key_prefix=prefix, read_block_ms=50, worker_heartbeat_seconds=0.05,
        worker_stale_after_seconds=0.3, worker_record_ttl_seconds=2, worker_shutdown_timeout_seconds=1,
    )
    broker = StreamBroker(redis, settings)
    store = InMemoryJobStore()
    tracker = Tracker()
    tasks = _tasks(tracker)
    manager = QueueManager(broker, store, tasks)
    registry = WorkerRegistry(redis, settings)
    workers: list[tuple[Worker, asyncio.Task]] = []

    def make_worker(name: str = "w1", concurrency: int = 3, start: bool = True) -> Worker:
        worker = Worker(broker, store, tasks, registry, name=name, concurrency=concurrency)
        if start:
            workers.append((worker, asyncio.create_task(worker.run())))
        return worker

    class Cluster:
        pass

    c = Cluster()
    c.settings, c.broker, c.store, c.tracker, c.manager, c.registry, c.make_worker = (
        settings, broker, store, tracker, manager, registry, make_worker)
    yield c
    for worker, task in workers:
        worker.request_stop("test teardown")
    await asyncio.gather(*(task for _, task in workers), return_exceptions=True)
    keys = [key async for key in redis.scan_iter(match=f"{prefix}:*")]
    if keys:
        await redis.delete(*keys)


async def _until(condition, timeout: float = 5.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if await condition():
            return
        await asyncio.sleep(0.02)
    raise AssertionError("condition not met in time")


async def _all_finished(store, n: int) -> bool:
    jobs, _ = await store.query(JobQuery(limit=500))
    return len(jobs) == n and all(j.status.terminal for j in jobs)


async def test_jobs_run_concurrently_up_to_the_workers_capacity(cluster) -> None:
    for _ in range(9):
        await cluster.manager.submit("nap", {"seconds": 0.2})
    started = time.monotonic()
    worker = cluster.make_worker(concurrency=3)
    await _until(lambda: _all_finished(cluster.store, 9))
    elapsed = time.monotonic() - started
    assert cluster.tracker.peak == 3 and worker.peak_active == 3  # never more than its capacity
    assert elapsed < 1.5  # three rounds of 0.2 s, not nine (1.8 s sequentially)
    jobs, _ = await cluster.store.query(JobQuery(limit=50))
    assert all(j.status is JobStatus.COMPLETED and j.attempts == 1 and j.worker == "w1" for j in jobs)


async def test_a_busy_worker_claims_no_more_than_its_free_slots(cluster) -> None:
    for _ in range(10):
        await cluster.manager.submit("nap", {"seconds": 0.3})
    cluster.make_worker(concurrency=2)
    inspector = QueueInspector(cluster.broker)
    samples = []
    for _ in range(10):
        samples.append((await inspector.stats("default")).pending)
        await asyncio.sleep(0.05)
    assert max(samples) <= 2  # the rest stay waiting for whoever is free


async def test_several_workers_share_a_queue_and_each_job_runs_once(cluster) -> None:
    jobs = [await cluster.manager.submit("nap", {"seconds": 0.1}) for _ in range(12)]
    cluster.make_worker("w1", concurrency=2)
    cluster.make_worker("w2", concurrency=2)
    await _until(lambda: _all_finished(cluster.store, 12))
    finished = [await cluster.store.get(j.id) for j in jobs]
    assert all(j.status is JobStatus.COMPLETED and j.attempts == 1 for j in finished)
    by_worker = {name: sum(j.worker == name for j in finished) for name in ("w1", "w2")}
    assert by_worker["w1"] > 0 and by_worker["w2"] > 0 and sum(by_worker.values()) == 12


async def test_workers_register_and_heartbeat_their_status(cluster) -> None:
    await cluster.manager.submit("nap", {"seconds": 0.5})
    cluster.make_worker("w1", concurrency=3)

    async def busy() -> bool:
        worker = await cluster.registry.get("w1")
        return worker is not None and worker.active == 1

    await _until(busy)
    [status] = await cluster.registry.list()
    assert (status.id, status.state, status.health, status.concurrency, status.queue) == (
        "w1", "running", "healthy", 3, "default")
    assert status.priorities == ["high", "normal", "low"] and len(status.active_jobs) == 1
    assert status.heartbeat_age_seconds < 0.3 and status.pid > 0 and status.version

    await _until(lambda: _all_finished(cluster.store, 1))
    await _until(lambda: _completed_count(cluster.registry, "w1", 1))


async def _completed_count(registry, name: str, n: int) -> bool:
    worker = await registry.get(name)
    return worker is not None and worker.completed == n


async def test_a_live_name_cannot_be_used_twice(cluster) -> None:
    cluster.make_worker("w1")
    await _until(lambda: _registered(cluster.registry, "w1"))
    with pytest.raises(WorkerNameInUse):
        await cluster.make_worker("w1", start=False).run()


async def _registered(registry, name: str) -> bool:
    return await registry.get(name) is not None


async def test_stopping_deregisters_and_frees_the_name(cluster) -> None:
    first = cluster.make_worker("w1")
    await _until(lambda: _registered(cluster.registry, "w1"))
    first.request_stop("test")
    await _until(lambda: _gone(cluster.registry, "w1"))
    await _until(lambda: _name_free(cluster.registry, "w1"))  # released just after the record is removed
    cluster.make_worker("w1")  # the name is free again
    await _until(lambda: _registered(cluster.registry, "w1"))


async def _name_free(registry, name: str) -> bool:
    return not await registry.redis.exists(registry.lock_key(name))


async def _gone(registry, name: str) -> bool:
    return await registry.get(name) is None


async def test_pause_and_resume_commands(cluster) -> None:
    worker = cluster.make_worker("w1")
    await _until(lambda: _registered(cluster.registry, "w1"))
    await cluster.registry.send_command("w1", "pause")
    await _until(lambda: _state(cluster.registry, "w1", "paused"))
    # A read already waiting when the pause arrived (up to read_block_ms) may
    # still deliver one batch; after that, nothing is claimed.
    await asyncio.sleep(0.1)
    job = await cluster.manager.submit("nap", {"seconds": 0})
    await asyncio.sleep(0.3)
    assert (await cluster.store.get(job.id)).status is JobStatus.PENDING  # paused: nothing claimed
    await cluster.registry.send_command("w1", "resume")
    await _until(lambda: _all_finished(cluster.store, 1))
    assert worker.state == "running"


async def _state(registry, name: str, state: str) -> bool:
    worker = await registry.get(name)
    return worker is not None and worker.state == state


async def test_drain_lets_running_jobs_finish_then_stops(cluster) -> None:
    job = await cluster.manager.submit("nap", {"seconds": 0.4})
    worker = cluster.make_worker("w1")
    await _until(lambda: _running(cluster.store, job.id))
    await _until(lambda: _registered(cluster.registry, "w1"))  # a job can start before the first heartbeat
    await cluster.registry.send_command("w1", "drain")
    await _until(lambda: _gone(cluster.registry, "w1"))
    assert worker.stop_reason == "drain command"
    assert (await cluster.store.get(job.id)).status is JobStatus.COMPLETED  # finished, not cancelled


async def _registered(registry, worker_id: str) -> bool:
    return await registry.get(worker_id) is not None


async def _running(store, job_id: str) -> bool:
    return (await store.get(job_id)).status is JobStatus.RUNNING


async def test_jobs_still_running_at_the_shutdown_deadline_are_cancelled_and_left_pending(cluster) -> None:
    cluster.settings.worker_shutdown_timeout_seconds = 0.1
    job = await cluster.manager.submit("nap", {"seconds": 30})
    worker = cluster.make_worker("w1")
    await _until(lambda: _running(cluster.store, job.id))
    await _until(lambda: _registered(cluster.registry, "w1"))  # a job can start before the first heartbeat
    worker.request_stop("test")
    await _until(lambda: _gone(cluster.registry, "w1"))
    assert (await cluster.store.get(job.id)).status is JobStatus.RUNNING  # runs again after a restart
    [pending] = await QueueInspector(cluster.broker).pending("default")
    assert pending.consumer == "w1"


async def test_a_worker_that_stops_heartbeating_turns_stale_and_its_name_frees_up(cluster) -> None:
    registry = cluster.registry
    # A "crashed" worker: registered and locked once, then silent.
    await registry.acquire_name("ghost", "token-1")
    info = cluster.make_worker("ghost", start=False).info()
    await registry.heartbeat(info.model_copy(update={"state": "running"}))
    assert (await registry.get("ghost")).health == "healthy"
    await asyncio.sleep(0.4)  # longer than worker_stale_after_seconds
    [ghost] = await registry.list()
    assert ghost.health == "stale" and ghost.heartbeat_age_seconds > 0.3
    await registry.acquire_name("ghost", "token-2")  # the lock expired: a replacement may start
    await registry.remove("ghost")
    assert await registry.list() == []


async def test_a_replaced_worker_steps_aside(cluster) -> None:
    worker = cluster.make_worker("w1")
    await _until(lambda: _registered(cluster.registry, "w1"))
    # Another process took the name (as if this one had been presumed dead).
    await cluster.registry.redis.set(cluster.registry.lock_key("w1"), "someone-else")
    await _until(lambda: _stopped(worker))
    assert worker.stop_reason == "name taken over"
    assert await cluster.registry.redis.get(cluster.registry.lock_key("w1")) == b"someone-else"  # not released


async def _stopped(worker: Worker) -> bool:
    return worker.state == "stopped"


async def test_heartbeat_failures_do_not_stop_the_worker(cluster, monkeypatch) -> None:
    from redis.exceptions import ConnectionError as RedisConnectionError

    calls = 0
    real = cluster.registry.heartbeat

    async def flaky(info: WorkerInfo):
        nonlocal calls
        calls += 1
        if calls <= 2:
            raise RedisConnectionError("blip")
        return await real(info)

    monkeypatch.setattr(cluster.registry, "heartbeat", flaky)
    cluster.make_worker("w1")
    await _until(lambda: _registered(cluster.registry, "w1"))
    await cluster.manager.submit("nap", {"seconds": 0})
    await _until(lambda: _all_finished(cluster.store, 1))


def test_worker_timing_settings_are_consistent() -> None:
    with pytest.raises(ValidationError):
        QueueSettings(_env_file=None, worker_heartbeat_seconds=10, worker_stale_after_seconds=5)
    with pytest.raises(ValidationError):
        QueueSettings(_env_file=None, worker_stale_after_seconds=60, worker_record_ttl_seconds=30)
