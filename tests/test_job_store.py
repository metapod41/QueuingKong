"""Job store contract: in-memory, SQLite and PostgreSQL behave identically (Brick 11)."""

import asyncio
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest

from conftest import migrated_engine
from database.engine import create_session_factory
from gateway.auth.models import Role, UserRecord
from gateway.auth.sql_repository import SqlUserRepository
from job_queue.ids import new_job_id
from job_queue.jobs import Job, JobError, JobStatus
from job_queue.store import InMemoryJobStore, JobQuery, SqlJobStore

T0 = datetime(2026, 12, 13, 9, 0, tzinfo=UTC)
OWNER = UserRecord(id=uuid4(), username="owner", password_hash="$argon2id$x", roles=frozenset({Role.USER}),
                   created_at=T0)


@pytest.fixture(params=["memory", "sqlite", pytest.param("postgres", marks=pytest.mark.postgres)])
async def store(request, tmp_path):
    if request.param == "memory":
        yield InMemoryJobStore()
        return
    async with migrated_engine(request.param, tmp_path) as engine:
        sessions = create_session_factory(engine)
        await SqlUserRepository(sessions).create(OWNER)  # jobs.submitted_by references users
        yield SqlJobStore(sessions)


def _job(minute: int = 0, task: str = "demo.echo", **fields) -> Job:
    values = {
        "id": new_job_id(now_ms=int((T0 + timedelta(minutes=minute)).timestamp() * 1000)),
        "task": task, "queue": "default", "priority": "normal", "status": JobStatus.PENDING,
        "payload": {"text": "hi", "nested": {"n": [1, 2]}}, "created_at": T0 + timedelta(minutes=minute),
    } | fields
    return Job(**values)


async def test_jobs_round_trip(store) -> None:
    job = await store.create(_job(submitted_by=OWNER.id, correlation_id="c-1", priority="high"))
    loaded = await store.get(job.id)
    assert (loaded.task, loaded.status, loaded.priority, loaded.payload) == (
        "demo.echo", JobStatus.PENDING, "high", {"text": "hi", "nested": {"n": [1, 2]}})
    assert (loaded.submitted_by, loaded.correlation_id, loaded.attempts) == (OWNER.id, "c-1", 0)
    assert loaded.created_at == T0 and loaded.result is None and loaded.error is None
    assert await store.get(new_job_id()) is None


async def test_the_full_lifecycle(store) -> None:
    job = await store.create(_job())
    running = await store.mark_running(job.id, "w1", T0 + timedelta(seconds=1))
    assert (running.status, running.attempts, running.worker) == (JobStatus.RUNNING, 1, "w1")
    done = await store.mark_completed(job.id, {"answer": 42, "items": ["a"]}, T0 + timedelta(seconds=3))
    assert done.status is JobStatus.COMPLETED and done.result == {"answer": 42, "items": ["a"]}
    assert done.duration_ms == 2000


async def test_failures_store_the_error(store) -> None:
    job = await store.create(_job())
    await store.mark_running(job.id, "w1", T0)
    failed = await store.mark_failed(job.id, JobError("ValueError", "bad", "Traceback..."), T0)
    assert failed.status is JobStatus.FAILED
    assert (await store.get(job.id)).error == {"type": "ValueError", "message": "bad", "traceback": "Traceback...",
                                                "kind": "permanent"}


async def test_illegal_transitions_change_nothing(store) -> None:
    job = await store.create(_job())
    assert await store.mark_completed(job.id, "x", T0) is None  # pending -> completed skips running
    await store.mark_running(job.id, "w1", T0)
    await store.mark_completed(job.id, "first", T0)
    # Terminal: nothing moves it again (a late duplicate can't overwrite the outcome).
    assert await store.mark_running(job.id, "w2", T0) is None
    assert await store.mark_failed(job.id, JobError("X", "late"), T0) is None
    assert await store.mark_completed(job.id, "second", T0) is None
    final = await store.get(job.id)
    assert (final.status, final.result, final.worker) == (JobStatus.COMPLETED, "first", "w1")
    assert await store.mark_running(new_job_id(), "w1", T0) is None  # no such job


async def test_rerunning_a_running_job_counts_the_attempt(store) -> None:
    job = await store.create(_job())
    await store.mark_running(job.id, "dead", T0)
    again = await store.mark_running(job.id, "w2", T0 + timedelta(minutes=5))
    assert (again.attempts, again.worker, again.started_at) == (2, "w2", T0 + timedelta(minutes=5))


async def test_pending_jobs_may_fail_directly(store) -> None:
    job = await store.create(_job())
    failed = await store.mark_failed(job.id, JobError("enqueue_failed", "redis down"), T0)
    assert failed.status is JobStatus.FAILED and failed.attempts == 0


async def test_queries_filter_and_page_newest_first(store) -> None:
    jobs = [await store.create(_job(minute=m, task="a" if m % 2 else "b", submitted_by=OWNER.id if m < 3 else None))
            for m in range(6)]
    await store.mark_failed(jobs[4].id, JobError("X", "y"), T0)

    first, cursor = await store.query(JobQuery(limit=4))
    rest, end = await store.query(JobQuery(limit=4, before_id=cursor))
    assert [j.id for j in first + rest] == [j.id for j in reversed(jobs)] and end is None

    assert [j.id for j in (await store.query(JobQuery(task="a")))[0]] == [jobs[5].id, jobs[3].id, jobs[1].id]
    assert [j.id for j in (await store.query(JobQuery(status=JobStatus.FAILED)))[0]] == [jobs[4].id]
    assert len((await store.query(JobQuery(submitted_by=OWNER.id)))[0]) == 3
    assert (await store.query(JobQuery(queue="other")))[0] == []


async def test_stats(store) -> None:
    for task in ("a", "a", "b"):
        await store.create(_job(task=task, submitted_by=OWNER.id if task == "b" else None))
    jobs, _ = await store.query(JobQuery(task="a"))
    await store.mark_failed(jobs[0].id, JobError("X", "y"), T0)
    stats = await store.stats()
    assert stats.by_status == {
        "scheduled": 0, "pending": 2, "running": 0, "retrying": 0, "completed": 0, "failed": 1, "cancelled": 0}
    assert [(c.task, c.pending, c.failed) for c in stats.by_task] == [("a", 1, 1), ("b", 1, 0)]
    mine = await store.stats(submitted_by=OWNER.id)
    assert mine.by_status["pending"] == 1 and [c.task for c in mine.by_task] == ["b"]


@pytest.mark.postgres
async def test_concurrent_completions_have_exactly_one_winner(tmp_path) -> None:
    """Two workers finishing the same job at once: the conditional update lets only one succeed."""
    async with migrated_engine("postgres", tmp_path) as engine:
        store = SqlJobStore(create_session_factory(engine))
        for _ in range(10):
            job = await store.create(_job())
            await store.mark_running(job.id, "w", T0)
            results = await asyncio.gather(
                store.mark_completed(job.id, "from w1", T0),
                store.mark_failed(job.id, JobError("X", "from w2"), T0),
                store.mark_completed(job.id, "from w3", T0),
            )
            assert sum(r is not None for r in results) == 1
            assert (await store.get(job.id)).status.terminal
