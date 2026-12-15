"""The message envelope and its wire format.

A message is stored in a Redis stream entry with two fields::

    v     = "1"                      envelope schema version
    body  = '{"id": "...", ...}'     the envelope as JSON

Why JSON: any language can produce and consume it, ``redis-cli XRANGE`` shows
it readably, and decoding it can't execute code. ``pickle`` would allow
remote code execution by anyone able to write to the queue, and ties
producers and consumers to Python and to identical class definitions.

Why a version field: producers and consumers are deployed separately, so the
format must be able to evolve. Consumers ignore unknown fields (a newer
producer may add optional ones) but refuse versions they don't understand.

Decoding never raises anything but :class:`MalformedMessage`, with a short
reason code, so a consumer can quarantine the entry instead of crashing on it
or retrying it forever (a "poison message").
"""

import json
import re
import uuid
from datetime import UTC, datetime
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, ValidationError

ENVELOPE_VERSION = "1"
Priority = Literal["high", "normal", "low"]
PRIORITIES: tuple[Priority, ...] = ("high", "normal", "low")  # consumption order
TASK_NAME = re.compile(r"^[a-z][a-z0-9_.]{0,99}$")  # anchored: pydantic patterns are searches, not full matches


class MalformedMessage(Exception):
    """A stream entry that can't be turned into a :class:`Message`."""

    def __init__(self, reason: str, detail: str = "") -> None:
        super().__init__(f"{reason}: {detail}" if detail else reason)
        self.reason = reason  # stable code: missing_body, invalid_json, unsupported_version...
        self.detail = detail


class Message(BaseModel):
    # Tolerant reader: fields added by newer producers are ignored, not fatal.
    model_config = ConfigDict(extra="ignore", frozen=True)

    id: str = Field(min_length=1, max_length=64)  # the message's own id (stream ids are Redis-assigned)
    task: str = Field(pattern=TASK_NAME.pattern)  # a name in the task registry (Brick 11)
    payload: dict[str, Any] = Field(default_factory=dict)
    queue: str
    created_at: datetime
    correlation_id: str | None = None  # links the job to the request that created it (Brick 9)
    submitted_by: str | None = None  # user id of the submitter, if any
    # Added in Brick 11 with a default, so version 1 envelopes without it stay valid.
    priority: Priority = "normal"
    # Failures already recorded when this message was scheduled (Brick 13). Lets a
    # worker tell the scheduled retry from an old message delivered again.
    retry: int = Field(default=0, ge=0)

    @classmethod
    def new(
        cls,
        task: str,
        payload: dict[str, Any] | None = None,
        *,
        queue: str,
        correlation_id: str | None = None,
        submitted_by: str | None = None,
        priority: Priority = "normal",
        message_id: str | None = None,
    ) -> "Message":
        return cls(
            id=message_id or uuid.uuid4().hex, task=task, payload=payload or {}, queue=queue,
            created_at=datetime.now(UTC), correlation_id=correlation_id, submitted_by=submitted_by,
            priority=priority,
        )


class MessageTooLarge(ValueError):
    def __init__(self, size: int, limit: int) -> None:
        super().__init__(f"message is {size} bytes; the limit is {limit}")
        self.size = size
        self.limit = limit


def encode(message: Message, max_bytes: int) -> dict[str, str]:
    """Stream fields for ``message``. Raises :class:`MessageTooLarge` beyond ``max_bytes``."""
    body = message.model_dump_json()
    size = len(body.encode("utf-8"))
    if size > max_bytes:
        raise MessageTooLarge(size, max_bytes)
    return {"v": ENVELOPE_VERSION, "body": body}


def _text(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, bytes):
        try:
            return value.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise MalformedMessage("invalid_encoding", "not UTF-8") from exc
    return str(value)


def decode(fields: dict[Any, Any] | None, max_bytes: int) -> Message:
    """Validate a stream entry's fields and return the message, or raise MalformedMessage."""
    if not fields:
        raise MalformedMessage("empty_entry")
    by_name = {_text(k): v for k, v in fields.items()}
    version = _text(by_name.get("v"))
    if version is None:
        raise MalformedMessage("missing_version")
    if version != ENVELOPE_VERSION:
        raise MalformedMessage("unsupported_version", f"v={version[:16]}")
    raw = by_name.get("body")
    if raw is None:
        raise MalformedMessage("missing_body")
    if len(raw) > max_bytes:
        raise MalformedMessage("too_large", f"{len(raw)} bytes")
    body = _text(raw)
    try:
        data = json.loads(body)
    except json.JSONDecodeError as exc:
        raise MalformedMessage("invalid_json", f"{exc.msg} at position {exc.pos}") from exc
    if not isinstance(data, dict):
        raise MalformedMessage("invalid_envelope", "body is not a JSON object")
    try:
        return Message.model_validate(data)
    except ValidationError as exc:
        # Field locations and error types only: never echo the (possibly sensitive) values.
        problems = "; ".join(f"{'.'.join(map(str, e['loc']))}: {e['type']}" for e in exc.errors()[:5])
        raise MalformedMessage("invalid_envelope", problems) from exc
