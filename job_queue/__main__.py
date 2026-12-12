"""Command-line producer, consumer and inspection tool.

    python -m job_queue submit default demo.echo --payload '{"text": "hi"}'
    python -m job_queue consume default --name worker-1
    python -m job_queue stats
    python -m job_queue peek default
    python -m job_queue pending default
    python -m job_queue malformed default

The consumer runs a few built-in demo tasks; the task registry that maps
task names to real functions is Brick 11. Settings come from ``QUEUE_*``.
"""

import argparse
import asyncio
import json
import logging
import os
import socket
import sys

from core.logging import configure_logging
from core.redis import describe_redis_url
from job_queue.broker import StreamBroker, create_queue_redis
from job_queue.config import QueueSettings
from job_queue.consumer import QueueConsumer
from job_queue.inspection import QueueInspector
from job_queue.messages import Message
from job_queue.producer import QueueProducer

logger = logging.getLogger("job_queue.cli")


async def demo_handler(message: Message) -> None:
    """Built-in tasks for trying the queue out."""
    if message.task == "demo.echo":
        logger.info("demo.echo: %s", json.dumps(message.payload)[:500])
    elif message.task == "demo.sleep":
        await asyncio.sleep(min(float(message.payload.get("seconds", 1)), 60))
        logger.info("demo.sleep: slept %ss", message.payload.get("seconds", 1))
    elif message.task == "demo.fail":
        raise RuntimeError("demo.fail always fails")
    else:
        raise LookupError(f"no handler for task '{message.task}'")


def _print(data) -> None:  # noqa: ANN001
    print(json.dumps(data, indent=2, default=str))


async def _main(args: argparse.Namespace, settings: QueueSettings) -> int:
    redis = create_queue_redis(settings, blocking_reads=args.command == "consume")
    broker = StreamBroker(redis, settings)
    inspector = QueueInspector(broker)
    try:
        if args.command == "submit":
            payload = json.loads(args.payload)
            submitted = await QueueProducer(broker).submit(args.queue, args.task, payload)
            _print({"message_id": submitted.message.id, "stream_id": submitted.stream_id, "queue": args.queue})
        elif args.command == "consume":
            consumer = QueueConsumer(broker, args.queue, args.name, demo_handler)
            try:
                if args.max:
                    await consumer.start()
                    await consumer.recover_pending()
                    while sum((consumer.stats.processed, consumer.stats.failed, consumer.stats.malformed)) < args.max:
                        await consumer.poll_once()
                else:
                    await consumer.run()
            finally:
                logger.info("Consumer '%s' stopping: %s", args.name, consumer.stats)
        elif args.command == "stats":
            _print([(await inspector.stats(q)).model_dump() for q in (args.queues or settings.queues)])
        elif args.command == "peek":
            _print([m.model_dump() for m in await inspector.peek(args.queue, args.count)])
        elif args.command == "pending":
            _print([p.model_dump() for p in await inspector.pending(args.queue, args.count)])
        elif args.command == "malformed":
            _print([m.model_dump() for m in await inspector.malformed(args.queue, args.count)])
    finally:
        await redis.aclose()
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m job_queue", description="QueuingKong queue tool")
    parser.add_argument("--log-format", choices=["text", "json"], default="text")
    parser.add_argument("--log-level", default="INFO")
    commands = parser.add_subparsers(dest="command", required=True)

    submit = commands.add_parser("submit", help="enqueue a message")
    submit.add_argument("queue")
    submit.add_argument("task")
    submit.add_argument("--payload", default="{}", help="JSON object")

    consume = commands.add_parser("consume", help="process messages with the demo tasks")
    consume.add_argument("queue")
    consume.add_argument("--name", default=f"{socket.gethostname()}-{os.getpid()}",
                         help="consumer name; reuse it after a restart to pick up unacknowledged messages")
    consume.add_argument("--max", type=int, default=0, help="stop after this many messages")

    stats = commands.add_parser("stats", help="depth, lag and consumers")
    stats.add_argument("queues", nargs="*")
    for name in ("peek", "pending", "malformed"):
        sub = commands.add_parser(name, help=f"show {name} messages")
        sub.add_argument("queue")
        sub.add_argument("--count", type=int, default=20)

    args = parser.parse_args(argv)
    configure_logging("job-queue", args.log_level.upper(), log_format=args.log_format)
    settings = QueueSettings()
    logger.debug("Queue Redis: %s", describe_redis_url(settings.redis_url))
    try:
        return asyncio.run(_main(args, settings))
    except KeyboardInterrupt:  # Ctrl+C: unacknowledged messages stay pending and are redelivered
        return 130


if __name__ == "__main__":
    sys.exit(main())
