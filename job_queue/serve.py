"""Builds and runs one worker or scheduler in this process (used by the CLI and the supervisor).

Signals: the first Ctrl+C / SIGTERM starts a graceful shutdown (stop claiming,
finish running jobs, deregister); a second one aborts immediately.
"""

import asyncio
import logging
import signal
from collections.abc import Callable

from redis.exceptions import RedisError

from database.engine import create_database_engine, create_session_factory, ensure_schema_is_current
from job_queue.broker import StreamBroker, create_queue_redis
from job_queue.config import QueueSettings
from job_queue.manager import QueueManager
from job_queue.registry import default_registry, load_task_modules
from job_queue.schedule_store import SqlScheduleStore
from job_queue.scheduler import Scheduler
from job_queue.store import SqlJobStore
from job_queue.worker import Worker
from job_queue.workers import WorkerNameInUse, WorkerRegistry

logger = logging.getLogger(__name__)

EXIT_OK, EXIT_CONFIG, EXIT_NAME_IN_USE, EXIT_UNAVAILABLE = 0, 2, 3, 4


def _install_signal_handlers(loop: asyncio.AbstractEventLoop, process: Worker | Scheduler) -> dict:
    received = 0

    def handler(signum, frame) -> None:  # noqa: ANN001
        nonlocal received
        received += 1
        if received > 1:
            raise KeyboardInterrupt  # second signal: stop now
        # Signal handlers run between bytecodes on the main thread; hand over to the loop.
        loop.call_soon_threadsafe(process.request_stop, f"signal {signal.Signals(signum).name}")

    previous = {}
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            previous[sig] = signal.signal(sig, handler)
        except (ValueError, OSError):  # not the main thread, or unsupported here
            pass
    return previous


async def serve(
    name: str,
    *,
    queue: str = "default",
    concurrency: int | None = None,
    settings: QueueSettings | None = None,
    should_stop: Callable[[], bool] | None = None,
) -> int:
    """Run one worker until it stops. Returns a process exit code."""
    settings = settings or QueueSettings()
    if settings.database_url is None:
        logger.error("QUEUE_DATABASE_URL is not set: workers record job outcomes in PostgreSQL")
        return EXIT_CONFIG
    load_task_modules(settings.task_modules)
    engine = create_database_engine(settings.database_url.get_secret_value())
    redis = create_queue_redis(settings, blocking_reads=True, max_connections=(concurrency or 4) + 10)
    try:
        await ensure_schema_is_current(engine)
        broker = StreamBroker(redis, settings)
        worker = Worker(
            broker, SqlJobStore(create_session_factory(engine)), default_registry, WorkerRegistry(redis, settings),
            name=name, queue=queue, concurrency=concurrency,
        )
        previous = _install_signal_handlers(asyncio.get_running_loop(), worker)
        watcher = None
        if should_stop is not None:  # e.g. the supervisor's shared stop flag

            async def watch() -> None:
                while not should_stop():
                    await asyncio.sleep(0.25)
                worker.request_stop("supervisor")

            watcher = asyncio.create_task(watch())
        try:
            await worker.run()
        except WorkerNameInUse as exc:
            logger.error("%s; choose another --name or stop the other worker", exc)
            return EXIT_NAME_IN_USE
        except (RedisError, OSError) as exc:
            logger.error("Cannot reach the queue's Redis (%s)", type(exc).__name__)
            return EXIT_UNAVAILABLE
        finally:
            if watcher is not None:
                watcher.cancel()
            for sig, handler in previous.items():
                signal.signal(sig, handler)
        return EXIT_OK
    finally:
        await redis.aclose()
        await engine.dispose()


async def serve_scheduler(name: str, *, settings: QueueSettings | None = None) -> int:
    """Run one scheduler until it is signalled to stop. Returns a process exit code."""
    settings = settings or QueueSettings()
    if settings.database_url is None:
        logger.error("QUEUE_DATABASE_URL is not set: schedules are stored in PostgreSQL")
        return EXIT_CONFIG
    load_task_modules(settings.task_modules)
    engine = create_database_engine(
        settings.database_url.get_secret_value(), application_name="queuingkong-scheduler")
    redis = create_queue_redis(settings)
    try:
        await ensure_schema_is_current(engine)
        sessions = create_session_factory(engine)
        manager = QueueManager(StreamBroker(redis, settings), SqlJobStore(sessions), default_registry)
        scheduler = Scheduler(manager, SqlScheduleStore(sessions), name=name)
        previous = _install_signal_handlers(asyncio.get_running_loop(), scheduler)
        try:
            await scheduler.run()
        finally:
            for sig, handler in previous.items():
                signal.signal(sig, handler)
        return EXIT_OK
    finally:
        await redis.aclose()
        await engine.dispose()
