"""Job queue messaging layer (Brick 10): envelope, broker, consumer, inspection.

Broker tests use the `redis` fixture, so they run against fakeredis and, when
reachable, a real Redis (each test under its own key prefix).
"""

import asyncio
import json
import uuid

import pytest
from pydantic import ValidationError
from redis.exceptions import ConnectionError as RedisConnectionError

from core.request_context import bind_request_context, current_correlation_id, current_request_id
from job_queue.broker import QueueFull, StreamBroker
from job_queue.config import QueueSettings
from job_queue.consumer import QueueConsumer, RejectMessage
from job_queue.inspection import QueueInspector
from job_queue.messages import ENVELOPE_VERSION, MalformedMessage, Message, MessageTooLarge, decode, encode

LIMIT = 64 * 1024


# --- Envelope -----------------------------------------------------------------------------


def _fields(body: str | bytes, version: str | bytes = ENVELOPE_VERSION) -> dict[bytes, bytes]:
    as_bytes = lambda v: v if isinstance(v, bytes) else v.encode()  # noqa: E731
    return {b"v": as_bytes(version), b"body": as_bytes(body)}


def test_messages_round_trip_through_the_wire_format() -> None:
    message = Message.new("emails.send", {"to": "a@example.com", "n": [1, 2]}, queue="default", correlation_id="c-1")
    fields = encode(message, LIMIT)
    assert fields["v"] == ENVELOPE_VERSION and json.loads(fields["body"])["task"] == "emails.send"
    assert decode({k.encode(): v.encode() for k, v in fields.items()}, LIMIT) == message


def test_unknown_fields_from_newer_producers_are_ignored() -> None:
    body = json.loads(encode(Message.new("a.b", queue="default"), LIMIT)["body"]) | {"tags": ["future-field"]}
    assert decode(_fields(json.dumps(body)), LIMIT).task == "a.b"


VALID_BODY = json.dumps({"id": "m1", "task": "a.b", "queue": "default", "created_at": "2026-12-12T10:00:00Z"})


@pytest.mark.parametrize(
    ("fields", "reason"),
    [
        ({}, "empty_entry"),
        ({b"body": VALID_BODY.encode()}, "missing_version"),
        (_fields(VALID_BODY, "2"), "unsupported_version"),
        ({b"v": b"1"}, "missing_body"),
        (_fields("{not json"), "invalid_json"),
        (_fields("[1, 2]"), "invalid_envelope"),
        (_fields(json.dumps({"id": "m1", "task": "Bad Task!", "queue": "q", "created_at": "2026-12-12T10:00:00Z"})),
         "invalid_envelope"),
        (_fields(json.dumps({"id": "m1", "task": "a.b", "queue": "q", "created_at": "x", "payload": [1]})),
         "invalid_envelope"),
        (_fields(b"\xff\xfe not utf-8"), "invalid_encoding"),
        (_fields("x" * (LIMIT + 1)), "too_large"),
    ],
)
def test_malformed_entries_are_classified(fields, reason) -> None:
    with pytest.raises(MalformedMessage) as caught:
        decode(fields, LIMIT)
    assert caught.value.reason == reason


def test_validation_details_never_echo_values() -> None:
    body = json.dumps({"id": "m1", "task": "a.b", "queue": "q", "created_at": "2026", "payload": "password=hunter2"})
    with pytest.raises(MalformedMessage) as caught:
        decode(_fields(body), LIMIT)
    assert "hunter2" not in str(caught.value) and "payload" in caught.value.detail


def test_oversized_messages_are_refused_by_the_producer() -> None:
    with pytest.raises(MessageTooLarge):
        encode(Message.new("a.b", {"blob": "x" * 2000}, queue="default"), 1000)


@pytest.mark.parametrize("queues", [["Bad Name"], ["ok", "ok"], ["1starts-with-digit"], []])
def test_queue_names_are_validated(queues) -> None:
    with pytest.raises(ValidationError):
        QueueSettings(_env_file=None, queues=queues)


# --- Broker and consumer --------------------------------------------------------------------


@pytest.fixture
async def make_broker(redis):
    """Factory for brokers that share one Redis, isolated under a unique key prefix."""
    prefix = f"qktest:{uuid.uuid4().hex[:8]}"

    def factory(**overrides) -> StreamBroker:
        settings = QueueSettings(_env_file=None, key_prefix=prefix, queues=["default", "other"], **overrides)
        return StreamBroker(redis, settings)

    yield factory
    keys = [key async for key in redis.scan_iter(match=f"{prefix}:*")]
    if keys:
        await redis.delete(*keys)


@pytest.fixture
async def broker(make_broker) -> StreamBroker:
    return make_broker()


class Recorder:
    def __init__(self, fail_tasks: frozenset[str] = frozenset()) -> None:
        self.seen: list[Message] = []
        self.context: list[tuple[str | None, str | None]] = []
        self.fail_tasks = fail_tasks

    async def __call__(self, message: Message) -> None:
        self.context.append((current_request_id(), current_correlation_id()))
        if message.task in self.fail_tasks:
            raise RuntimeError("task failed")
        self.seen.append(message)


async def _publish(broker: StreamBroker, *numbers: int, task: str = "demo.echo", queue: str = "default") -> list[str]:
    return [await broker.publish(Message.new(task, {"n": n}, queue=queue)) for n in numbers]


def _consumer(broker: StreamBroker, handler, name: str = "c1", **kwargs) -> QueueConsumer:
    kwargs.setdefault("block_ms", 10)
    return QueueConsumer(broker, "default", name, handler, **kwargs)


async def test_messages_are_consumed_in_fifo_order_and_removed_once_acknowledged(broker) -> None:
    await _publish(broker, 1, 2, 3, 4, 5)
    handler = Recorder()
    consumer = _consumer(broker, handler)
    await consumer.start()
    while await consumer.poll_once():
        pass
    assert [m.payload["n"] for m in handler.seen] == [1, 2, 3, 4, 5]
    stats = await QueueInspector(broker).stats("default")
    assert (stats.length, stats.waiting, stats.pending) == (0, 0, 0)
    assert consumer.stats.processed == 5


async def test_messages_published_before_the_group_existed_are_delivered(broker) -> None:
    message = Message.new("demo.echo", {"n": 1}, queue="default")
    await broker.redis.xadd(broker.stream_key("default"), encode(message, LIMIT))  # no group yet
    handler = Recorder()
    consumer = _consumer(broker, handler)
    await consumer.start()
    await consumer.poll_once()
    assert handler.seen == [message]


async def test_each_message_goes_to_exactly_one_consumer_of_the_group(broker) -> None:
    await _publish(broker, *range(10))
    first, second = Recorder(), Recorder()
    consumers = [_consumer(broker, first, "c1", count=1), _consumer(broker, second, "c2", count=1)]
    await consumers[0].start()
    while sum([await c.poll_once() for c in consumers]):
        pass
    one = {m.payload["n"] for m in first.seen}
    two = {m.payload["n"] for m in second.seen}
    assert one and two and not one & two and one | two == set(range(10))


async def test_a_failed_task_stays_pending_and_does_not_block_the_queue(broker) -> None:
    await broker.publish(Message.new("demo.fail", queue="default"))
    await _publish(broker, 2)
    handler = Recorder(fail_tasks=frozenset({"demo.fail"}))
    consumer = _consumer(broker, handler)
    await consumer.start()
    await consumer.poll_once()
    assert [m.payload["n"] for m in handler.seen] == [2]  # the next message still ran
    inspector = QueueInspector(broker)
    [pending] = await inspector.pending("default")
    assert (pending.consumer, pending.deliveries) == ("c1", 1)
    assert (await inspector.stats("default")).pending == 1
    assert consumer.stats.failed == 1


async def test_a_restarted_consumer_redelivers_its_unacknowledged_messages(broker) -> None:
    await _publish(broker, 1, 2)
    # The consumer receives both messages, then "crashes" before handling them.
    delivered = await broker.read_new("default", "worker-a", count=10, block_ms=None)
    assert len(delivered) == 2

    # Another consumer name doesn't get them: taking over a dead consumer's
    # messages is Brick 15 (XAUTOCLAIM), not ordinary delivery.
    other = Recorder()
    assert await _consumer(broker, other, "worker-b").recover_pending() == 0

    handler = Recorder()
    restarted = _consumer(broker, handler, "worker-a")
    assert await restarted.recover_pending() == 2
    assert [m.payload["n"] for m in handler.seen] == [1, 2]
    assert (await QueueInspector(broker).stats("default")).length == 0


async def test_redelivery_increments_the_delivery_count(broker) -> None:
    await broker.publish(Message.new("demo.fail", queue="default"))
    failing = Recorder(fail_tasks=frozenset({"demo.fail"}))
    consumer = _consumer(broker, failing)
    await consumer.start()
    await consumer.poll_once()
    await _consumer(broker, failing).recover_pending()  # restart: delivered again, fails again
    [pending] = await QueueInspector(broker).pending("default")
    assert pending.deliveries == 2


async def test_acknowledging_twice_is_harmless(broker) -> None:
    await _publish(broker, 1)
    [entry] = await broker.read_new("default", "c1", count=1, block_ms=None)
    assert await broker.ack("default", entry.stream_id) is True
    assert await broker.ack("default", entry.stream_id) is False


async def test_malformed_messages_are_quarantined_and_the_consumer_carries_on(broker) -> None:
    await _publish(broker, 1)
    await broker.redis.xadd(broker.stream_key("default"), {"v": "1", "body": "not json Bearer abc.def.ghi"})
    await broker.redis.xadd(broker.stream_key("default"), {"something": "else"})
    await _publish(broker, 2)
    handler = Recorder()
    consumer = _consumer(broker, handler)
    await consumer.start()
    await consumer.poll_once()

    assert [m.payload["n"] for m in handler.seen] == [1, 2]
    assert consumer.stats.malformed == 2
    inspector = QueueInspector(broker)
    stats = await inspector.stats("default")
    assert (stats.length, stats.pending, stats.malformed) == (0, 0, 2)
    newest, oldest = await inspector.malformed("default")
    assert (oldest.reason, newest.reason) == ("invalid_json", "missing_version")
    assert oldest.consumer == "c1" and oldest.original_id
    assert oldest.raw["v"] == "1" and "abc.def.ghi" not in oldest.raw["body"]  # credentials masked


async def test_quarantine_is_bounded(make_broker) -> None:
    broker = make_broker(malformed_max_length=10)
    for _ in range(300):
        await broker.redis.xadd(broker.stream_key("default"), {"junk": "1"})
    consumer = _consumer(broker, Recorder(), count=100)
    await consumer.start()
    while await consumer.poll_once():
        pass
    # MAXLEN ~ trims whole internal nodes, so "about" the limit, never unbounded.
    assert consumer.stats.malformed == 300
    assert await broker.redis.xlen(broker.malformed_key("default")) < 300


async def test_an_entry_deleted_while_pending_is_cleared(broker) -> None:
    [stream_id] = await _publish(broker, 1)
    await broker.read_new("default", "c1", count=1, block_ms=None)
    await broker.redis.xdel(broker.stream_key("default"), stream_id)
    handler = Recorder()
    await _consumer(broker, handler).recover_pending()
    assert handler.seen == [] and await QueueInspector(broker).pending("default") == []


async def test_full_queues_refuse_new_messages_counting_in_flight_ones(make_broker) -> None:
    broker = make_broker(max_length=2)
    await _publish(broker, 1, 2)
    with pytest.raises(QueueFull):
        await _publish(broker, 3)
    [entry] = await broker.read_new("default", "c1", count=1, block_ms=None)
    with pytest.raises(QueueFull):  # delivered but unacknowledged still counts
        await _publish(broker, 3)
    await broker.ack("default", entry.stream_id)
    await _publish(broker, 3)


async def test_the_bound_holds_under_concurrent_producers(make_broker) -> None:
    broker = make_broker(max_length=5)
    results = await asyncio.gather(*[_publish(broker, n) for n in range(20)], return_exceptions=True)
    assert sum(not isinstance(r, Exception) for r in results) == 5
    assert all(isinstance(r, QueueFull) for r in results if isinstance(r, Exception))


async def test_messages_are_processed_under_their_correlation_id(broker) -> None:
    await broker.publish(Message.new("demo.echo", {"n": 1}, queue="default", correlation_id="checkout-42",
                                     submitted_by="user-1"))
    handler = Recorder()
    consumer = _consumer(broker, handler)
    await consumer.start()
    await consumer.poll_once()
    [(request_id, correlation_id)] = handler.context
    assert correlation_id == "checkout-42"  # logs while processing join the original request's
    assert request_id and request_id != correlation_id  # but the processing has its own request id
    assert handler.seen[0].submitted_by == "user-1"


async def test_queues_are_independent(broker) -> None:
    await _publish(broker, 1, queue="other")
    handler = Recorder()
    consumer = _consumer(broker, handler)
    await consumer.start()
    assert await consumer.poll_once() == 0
    assert (await QueueInspector(broker).stats("other")).length == 1


async def test_inspection(broker) -> None:
    await _publish(broker, 1, 2, 3)
    await broker.redis.xadd(broker.stream_key("default"), {"v": "1", "body": "{"})
    await broker.read_new("default", "c1", count=1, block_ms=None)  # one in flight
    inspector = QueueInspector(broker)

    stats = await inspector.stats("default")
    assert (stats.length, stats.waiting, stats.pending, stats.max_length) == (4, 3, 1, 100_000)
    assert [c.name for c in stats.consumers] == ["c1"] and stats.consumers[0].pending == 1
    assert stats.oldest_waiting_age_seconds is not None and stats.oldest_waiting_age_seconds >= 0
    assert stats.oldest_pending_idle_ms is not None

    peeked = await inspector.peek("default")
    assert [m.state for m in peeked] == ["pending", "waiting", "waiting", "waiting"]
    assert [m.message.payload["n"] for m in peeked[:3]] == [1, 2, 3]
    assert peeked[3].message is None and peeked[3].malformed_reason == "invalid_json"


async def test_inspecting_a_queue_that_was_never_used(broker) -> None:
    inspector = QueueInspector(broker)
    stats = await inspector.stats("other")
    assert (stats.length, stats.pending, stats.consumers, stats.oldest_waiting_age_seconds) == (0, 0, [], None)
    assert await inspector.pending("other") == [] and await inspector.peek("other") == []


async def test_the_run_loop_survives_redis_errors_and_stops_on_request(broker) -> None:
    await _publish(broker, 1)
    handler = Recorder()
    consumer = _consumer(broker, handler, error_backoff=0.01)
    real_read = broker.read_new
    calls = 0

    async def flaky_read(*args, **kwargs):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise RedisConnectionError("connection reset")
        return await real_read(*args, **kwargs)

    broker.read_new = flaky_read
    stop = asyncio.Event()
    task = asyncio.create_task(consumer.run(stop))
    for _ in range(200):
        if handler.seen:
            break
        await asyncio.sleep(0.01)
    stop.set()
    await asyncio.wait_for(task, 2)
    assert [m.payload["n"] for m in handler.seen] == [1] and calls >= 2


async def test_cancelling_a_task_mid_flight_leaves_the_message_pending(broker) -> None:
    await _publish(broker, 1)
    started = asyncio.Event()

    async def slow(message: Message) -> None:
        started.set()
        await asyncio.sleep(30)

    consumer = _consumer(broker, slow)
    await consumer.start()
    task = asyncio.create_task(consumer.poll_once())
    await started.wait()
    task.cancel()  # e.g. Ctrl+C during shutdown
    with pytest.raises(asyncio.CancelledError):
        await task
    [pending] = await QueueInspector(broker).pending("default")
    assert pending.consumer == "c1"  # delivered again when c1 restarts


# --- Priority lanes (Brick 11) ----------------------------------------------------------------

ALL_LANES = ("high", "normal", "low")


async def _publish_lane(broker: StreamBroker, priority: str, *numbers: int) -> None:
    for n in numbers:
        await broker.publish(Message.new("demo.echo", {"n": n}, queue="default", priority=priority))


async def test_priorities_go_to_separate_lanes_with_a_shared_hash_tag(broker) -> None:
    keys = [broker.stream_key("default", p) for p in ALL_LANES]
    assert keys[1] == broker.stream_key("default")  # normal keeps the Brick 10 key
    assert len(set(keys)) == 3 and all("{default}" in key for key in keys)
    await _publish_lane(broker, "high", 1)
    assert await broker.redis.xlen(keys[0]) == 1 and await broker.redis.xlen(keys[1]) == 0


async def test_lanes_are_consumed_in_strict_priority_order(broker) -> None:
    broker.settings.priority_policy = "strict"
    await _publish_lane(broker, "low", 1, 2)
    await _publish_lane(broker, "normal", 3, 4)
    await _publish_lane(broker, "high", 5, 6)
    handler = Recorder()
    consumer = _consumer(broker, handler, count=1, priorities=("low", "high", "normal"))  # order given doesn't matter
    await consumer.start()
    await consumer.poll_once()
    await _publish_lane(broker, "high", 7)  # arrives mid-way: still goes before normal and low
    while await consumer.poll_once():
        pass
    assert [m.payload["n"] for m in handler.seen] == [5, 6, 7, 3, 4, 1, 2]


async def test_an_idle_multi_lane_consumer_wakes_for_any_lane(broker) -> None:
    handler = Recorder()
    consumer = _consumer(broker, handler, priorities=ALL_LANES, block_ms=2000)
    await consumer.start()
    poll = asyncio.create_task(consumer.poll_once())
    await asyncio.sleep(0.05)  # it is now blocked on all three lanes
    await _publish_lane(broker, "low", 9)
    assert await asyncio.wait_for(poll, 3) == 1
    assert [m.payload["n"] for m in handler.seen] == [9]


async def test_block_zero_means_do_not_wait(broker) -> None:
    """Redis treats BLOCK 0 as 'forever'; the broker translates it to a non-blocking read."""
    await broker.ensure_groups("default")
    assert await asyncio.wait_for(broker.read_new("default", "c1", count=1, block_ms=0), 2) == []
    assert await asyncio.wait_for(broker.read_new_any("default", "c1", ALL_LANES, count=1, block_ms=0), 2) == []


async def test_restart_recovery_covers_every_lane(broker) -> None:
    await _publish_lane(broker, "high", 1)
    await _publish_lane(broker, "low", 2)
    await broker.ensure_groups("default")
    await broker.read_new("default", "w", count=5, block_ms=None, priority="high")
    await broker.read_new("default", "w", count=5, block_ms=None, priority="low")
    handler = Recorder()
    assert await _consumer(broker, handler, "w", priorities=ALL_LANES).recover_pending() == 2
    assert [m.payload["n"] for m in handler.seen] == [1, 2]
    for lane in ALL_LANES:
        assert await broker.redis.xlen(broker.stream_key("default", lane)) == 0  # acknowledged in its own lane


async def test_the_length_limit_applies_per_lane(make_broker) -> None:
    broker = make_broker(max_length=1)
    await _publish_lane(broker, "normal", 1)
    await _publish_lane(broker, "high", 2)  # a full normal lane doesn't block urgent work
    with pytest.raises(QueueFull):
        await _publish_lane(broker, "normal", 3)


async def test_lane_inspection(broker) -> None:
    await _publish_lane(broker, "high", 1, 2)
    inspector = QueueInspector(broker)
    stats = await inspector.stats("default", "high")
    assert (stats.priority, stats.length) == ("high", 2)
    assert (await inspector.stats("default")).length == 0
    assert [m.message.priority for m in await inspector.peek("default", priority="high")] == ["high", "high"]


async def test_a_handler_can_reject_a_message_into_quarantine(broker) -> None:
    await _publish(broker, 1, 2)

    async def picky(message: Message) -> None:
        if message.payload["n"] == 1:
            raise RejectMessage("unknown_job", "no record")

    consumer = _consumer(broker, picky)
    await consumer.start()
    await consumer.poll_once()
    [quarantined] = await QueueInspector(broker).malformed("default")
    assert (quarantined.reason, quarantined.detail) == ("unknown_job", "no record")
    assert (await QueueInspector(broker).stats("default")).length == 0
