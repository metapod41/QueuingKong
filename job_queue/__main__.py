"""Command-line worker, job submission and inspection.

    python -m job_queue tasks
    python -m job_queue submit demo.echo --payload '{"text": "hi"}' [--priority high]
    python -m job_queue worker --name worker-1 [--queue default] [--max N]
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
import os
import socket
import sys

from core.logging import configure_logging
from database.engine import create_database_engine, create_session_factory, ensure_schema_is_current
from job_queue.broker import StreamBroker, create_queue_redis
from job_queue.config import QueueSettings
from job_queue.inspection import QueueInspector
from job_queue.jobs import JobStatus, JobView
from job_queue.manager import QueueManager
from job_queue.messages import PRIORITIES
from job_queue.registry import default_registry, load_task_modules
from job_queue.runner import JobRunner
from job_queue.store import JobQuery, SqlJobStore

logger = logging.getLogger("job_queue.cli")

JOB_COMMANDS = {"submit", "worker", "job", "jobs"}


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
    redis = create_queue_redis(settings, blocking_reads=args.command == "worker")
    broker = StreamBroker(redis, settings)
    try:
        if engine is not None:
            store = SqlJobStore(create_session_factory(engine))
            manager = QueueManager(broker, store, default_registry)
        if args.command == "submit":
            job = await manager.submit(args.task, json.loads(args.payload), priority=args.priority)
            _print(JobView.of(job).model_dump(mode="json"))
        elif args.command == "worker":
            runner = JobRunner(broker, store, default_registry, queue=args.queue, name=args.name)
            try:
                if args.max:
                    await runner.consumer.start()
                    await runner.consumer.recover_pending()
                    while sum((runner.stats.completed, runner.stats.failed, runner.stats.duplicates,
                               runner.consumer.stats.malformed)) < args.max:
                        await runner.consumer.poll_once()
                else:
                    await runner.run()
            finally:
                logger.info("Worker '%s' stopping: %s", args.name, runner.stats)
        elif args.command == "job":
            job = await manager.get(args.job_id)
            if job is None:
                print(f"job {args.job_id} not found", file=sys.stderr)
                return 1
            _print(JobView.of(job).model_dump(mode="json"))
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

    worker = commands.add_parser("worker", help="run jobs from a queue")
    worker.add_argument("--queue", default="default")
    worker.add_argument("--name", default=f"{socket.gethostname()}-{os.getpid()}",
                        help="consumer name; reuse it after a restart to resume unacknowledged jobs")
    worker.add_argument("--max", type=int, default=0, help="stop after this many messages")

    job = commands.add_parser("job", help="show one job")
    job.add_argument("job_id")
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
    try:
        return asyncio.run(_main(args, QueueSettings()))
    except KeyboardInterrupt:  # Ctrl+C: the running job stays RUNNING and is redelivered later
        return 130


if __name__ == "__main__":
    sys.exit(main())
