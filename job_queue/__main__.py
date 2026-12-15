"""Command-line worker, job submission and inspection.

    python -m job_queue tasks
    python -m job_queue submit demo.echo --payload '{"text": "hi"}' [--priority high]
    python -m job_queue worker --name worker-1 [--queue default] [--concurrency 4] [--processes 1]
    python -m job_queue submit demo.echo --payload '{"text": "later"}' --delay 60
    python -m job_queue scheduler [--name scheduler-1]
    python -m job_queue cancel <job id>
    python -m job_queue schedules | schedulers
    python -m job_queue dead-letters
    python -m job_queue requeue <job id> | discard <job id>
    python -m job_queue workers
    python -m job_queue worker-control <worker id> pause|resume|drain
    python -m job_queue job <job id>
    python -m job_queue jobs [--status failed]
    python -m job_queue stats | peek | pending | malformed ...

Job commands need ``QUEUE_DATABASE_URL`` (the database the gateway uses),
because job records are shared between the gateway and the workers. The queue
inspection commands only need Redis. Tasks come from ``QUEUE_TASK_MODULES``.
"""

import argparse
import asyncio
import json
import logging
import re
import sys
from datetime import UTC, datetime, timedelta

from core.logging import configure_logging
from database.engine import create_database_engine, create_session_factory, ensure_schema_is_current
from job_queue.broker import StreamBroker, create_queue_redis
from job_queue.config import QueueSettings
from job_queue.inspection import QueueInspector
from job_queue.jobs import JobStatus, JobView
from job_queue.manager import EnqueueFailed, InvalidRunTime, NotCancellable, NotRequeueable, QueueManager
from job_queue.messages import PRIORITIES
from job_queue.registry import default_registry, load_task_modules
from job_queue.schedule_store import SqlScheduleStore
from job_queue.scheduler import SchedulerRegistry
from job_queue.schedules import ScheduleView
from job_queue.serve import serve, serve_scheduler
from job_queue.store import JobQuery, SqlJobStore
from job_queue.supervisor import Supervisor
from job_queue.worker import default_worker_name
from job_queue.workers import WORKER_ID, WorkerRegistry

logger = logging.getLogger("job_queue.cli")

JOB_COMMANDS = {"submit", "job", "jobs", "dead-letters", "requeue", "discard", "cancel", "schedules"}


def _print(data) -> None:  # noqa: ANN001
    print(json.dumps(data, indent=2, default=str))


async def _main(args: argparse.Namespace, settings: QueueSettings) -> int:
    load_task_modules(settings.task_modules)
    if args.command == "tasks":
        _print([{"name": t.name, "queue": t.queue, "priority": t.priority, "description": t.description,
                 "payload_schema": t.schema()} for t in default_registry.all()])
        return 0

    engine = None
    if args.command in JOB_COMMANDS:
        if settings.database_url is None:
            print("QUEUE_DATABASE_URL is not set: job records live in PostgreSQL, shared by the gateway "
                  "and every worker.", file=sys.stderr)
            return 2
        engine = create_database_engine(settings.database_url.get_secret_value())
        await ensure_schema_is_current(engine)
    redis = create_queue_redis(settings)
    broker = StreamBroker(redis, settings)
    try:
        if engine is not None:
            store = SqlJobStore(create_session_factory(engine))
            manager = QueueManager(broker, store, default_registry)
        if args.command == "submit":
            run_at = datetime.now(UTC) + timedelta(seconds=args.delay) if args.delay else args.at
            try:
                job = await manager.submit(args.task, json.loads(args.payload), priority=args.priority, run_at=run_at)
            except InvalidRunTime as exc:
                print(exc, file=sys.stderr)
                return 1
            _print(JobView.of(job).model_dump(mode="json"))
        elif args.command == "workers":
            _print([w.model_dump(mode="json") for w in await WorkerRegistry(redis, settings).list()])
        elif args.command == "schedulers":
            _print([s.model_dump(mode="json") for s in await SchedulerRegistry(redis, settings).running()])
        elif args.command == "schedules":
            items, _ = await SqlScheduleStore(create_session_factory(engine)).page(limit=args.count)
            _print([ScheduleView.of(s).model_dump(mode="json") for s in items])
        elif args.command == "worker-control":
            registry = WorkerRegistry(redis, settings)
            if await registry.get(args.worker_id) is None:
                print(f"no worker named {args.worker_id}", file=sys.stderr)
                return 1
            await registry.send_command(args.worker_id, args.command_name)
            print(f"sent '{args.command_name}' to {args.worker_id}; it applies on the next heartbeat")
        elif args.command == "job":
            job = await manager.get(args.job_id)
            if job is None:
                print(f"job {args.job_id} not found", file=sys.stderr)
                return 1
            _print(JobView.of(job).model_dump(mode="json"))
        elif args.command in ("requeue", "discard", "cancel"):
            try:
                job = await getattr(manager, args.command)(args.job_id)
            except (NotRequeueable, NotCancellable, EnqueueFailed) as exc:
                print(exc, file=sys.stderr)
                return 1
            if job is None:
                print(f"job {args.job_id} not found (or not in the dead-letter queue)", file=sys.stderr)
                return 1
            _print(JobView.of(job).model_dump(mode="json"))
        elif args.command == "dead-letters":
            items, _ = await manager.list(JobQuery(dead_lettered=True, limit=args.count))
            _print([JobView.of(j).model_dump(mode="json") for j in items])
        elif args.command == "jobs":
            items, _ = await manager.list(JobQuery(status=JobStatus(args.status) if args.status else None,
                                                   limit=args.count))
            _print([JobView.of(j).model_dump(mode="json") for j in items])
        else:
            inspector = QueueInspector(broker)
            if args.command == "stats":
                _print([(await inspector.stats(q, p)).model_dump()
                        for q in (args.queues or settings.queues) for p in PRIORITIES])
            elif args.command == "peek":
                _print([m.model_dump() for m in await inspector.peek(args.queue, args.count, args.priority)])
            elif args.command == "pending":
                _print([p.model_dump() for p in await inspector.pending(args.queue, args.count, args.priority)])
            elif args.command == "malformed":
                _print([m.model_dump() for m in await inspector.malformed(args.queue, args.count)])
    finally:
        await redis.aclose()
        if engine is not None:
            await engine.dispose()
    return 0


def _moment(text: str) -> datetime:
    try:
        moment = datetime.fromisoformat(text)
    except ValueError:
        moment = None
    if moment is None or moment.tzinfo is None:
        raise argparse.ArgumentTypeError("use ISO 8601 with a UTC offset, e.g. 2027-01-31T09:00:00+01:00")
    return moment


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m job_queue", description="QueuingKong job queue tool")
    parser.add_argument("--log-format", choices=["text", "json"], default="text")
    parser.add_argument("--log-level", default="INFO")
    commands = parser.add_subparsers(dest="command", required=True)

    commands.add_parser("tasks", help="list registered tasks")
    submit = commands.add_parser("submit", help="submit a job")
    submit.add_argument("task")
    submit.add_argument("--payload", default="{}", help="JSON object")
    submit.add_argument("--priority", choices=PRIORITIES)
    when = submit.add_mutually_exclusive_group()
    when.add_argument("--delay", type=float, help="run after this many seconds (needs a running scheduler)")
    when.add_argument("--at", type=_moment, help="run at this time, e.g. 2027-01-31T09:00:00+01:00")

    scheduler = commands.add_parser("scheduler", help="queue scheduled jobs and fire recurring schedules")
    scheduler.add_argument("--name", default=default_worker_name())
    commands.add_parser("schedulers", help="list running schedulers")
    commands.add_parser("schedules", help="list recurring schedules").add_argument("--count", type=int, default=50)

    worker = commands.add_parser("worker", help="run jobs from a queue")
    worker.add_argument("--queue", default="default")
    worker.add_argument("--name", default=default_worker_name(),
                        help="worker name; reuse it after a restart to resume unacknowledged jobs")
    worker.add_argument("--concurrency", type=int, help="jobs per process at once (default QUEUE_WORKER_CONCURRENCY)")
    worker.add_argument("--processes", type=int, default=1, help="worker processes, named <name>-1..N")

    commands.add_parser("workers", help="list registered workers and their health")
    control = commands.add_parser("worker-control", help="pause, resume or drain a worker")
    control.add_argument("worker_id")
    control.add_argument("command_name", choices=["pause", "resume", "drain"])

    job = commands.add_parser("job", help="show one job")
    job.add_argument("job_id")
    for name, text in (("requeue", "run a failed job again"), ("discard", "drop a job from the dead-letter queue"),
                       ("cancel", "cancel a waiting job, or stop a running one")):
        commands.add_parser(name, help=text).add_argument("job_id")
    dead = commands.add_parser("dead-letters", help="jobs that failed for good")
    dead.add_argument("--count", type=int, default=20)
    jobs = commands.add_parser("jobs", help="list recent jobs")
    jobs.add_argument("--status", choices=[s.value for s in JobStatus])
    jobs.add_argument("--count", type=int, default=20)

    stats = commands.add_parser("stats", help="depth, lag and consumers per lane")
    stats.add_argument("queues", nargs="*")
    for name in ("peek", "pending", "malformed"):
        sub = commands.add_parser(name, help=f"show {name} messages")
        sub.add_argument("queue")
        sub.add_argument("--count", type=int, default=20)
        if name != "malformed":
            sub.add_argument("--priority", choices=PRIORITIES, default="normal")

    args = parser.parse_args(argv)
    configure_logging("job-queue", args.log_level.upper(), log_format=args.log_format)
    if args.command in ("worker", "scheduler") and not re.fullmatch(WORKER_ID, args.name):
        parser.error("--name: 1-128 of A-Z a-z 0-9 . _ : - starting with a letter or digit")
    if args.command == "scheduler":
        try:
            return asyncio.run(serve_scheduler(args.name))
        except KeyboardInterrupt:
            return 130
    if args.command == "worker":
        if args.concurrency is not None and args.concurrency < 1:
            parser.error("--concurrency must be at least 1")
        if args.processes > 1:
            settings = QueueSettings()
            return Supervisor(
                args.name, args.processes, queue=args.queue, concurrency=args.concurrency,
                log_format=args.log_format, log_level=args.log_level.upper(),
                shutdown_timeout=settings.worker_shutdown_timeout_seconds,
            ).run()
        try:
            return asyncio.run(serve(args.name, queue=args.queue, concurrency=args.concurrency))
        except KeyboardInterrupt:  # second Ctrl+C: running jobs stay RUNNING and are redelivered later
            return 130
    try:
        return asyncio.run(_main(args, QueueSettings()))
    except KeyboardInterrupt:  # Ctrl+C: the running job stays RUNNING and is redelivered later
        return 130


if __name__ == "__main__":
    sys.exit(main())
