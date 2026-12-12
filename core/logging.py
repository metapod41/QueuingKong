"""Centralised logging configuration.

One function configures the root logger and Uvicorn's loggers with the same
handler and format. Every record is stamped with the service name and, while a
request is being handled, its request and correlation IDs.

Two output formats:

* ``json``: one JSON object per line (timestamp, level, service, logger,
  message, request_id, correlation_id, plus any ``extra=`` fields and the
  exception). For log collectors (Loki, ELK, CloudWatch): every field is
  queryable without parsing free text.
* ``text``: aligned columns for a developer's terminal.

Both formats pass through :mod:`core.redaction`, so a token or password that
ends up in a message or an extra field is masked before it is written.
"""

import atexit
import copy
import json
import logging
import logging.config
import logging.handlers
import queue
from datetime import UTC, datetime
from typing import Any, Literal

from core.redaction import redact, redact_text
from core.request_context import correlation_id_var, request_id_var

LOG_FORMAT = "%(asctime)s | %(levelname)-8s | %(service)-20s | %(request_ref)-8s | %(name)s | %(message)s"
DATE_FORMAT = "%Y-%m-%d %H:%M:%S"

# Uvicorn installs its own handlers on these loggers. We clear them and let the
# records propagate to the root handler so all output shares one format.
_UVICORN_LOGGERS = ("uvicorn", "uvicorn.error")
# Uvicorn's access log is replaced by RequestContextMiddleware's, which knows
# the request ID, the duration, the caller and the route.
_DISABLED_LOGGERS = ("uvicorn.access",)

# Attributes every LogRecord has; anything else on a record came from extra=.
_RECORD_ATTRIBUTES = frozenset(logging.LogRecord("", 0, "", 0, "", None, None).__dict__) | {
    "message", "asctime", "service", "request_id", "correlation_id", "request_ref", "taskName",
    "color_message",  # Uvicorn's ANSI-coloured duplicate of the message
}

# httpx logs every request's full URL, query string included, at INFO. Query
# strings can carry credentials (api_key=..., token=...), so these libraries
# only log warnings and above.
_QUIET_LIBRARY_LOGGERS = ("httpx", "httpcore")


class ServiceNameFilter(logging.Filter):
    """Adds a ``service`` attribute to every record passing through a handler."""

    def __init__(self, service_name: str) -> None:
        super().__init__()
        self.service_name = service_name

    def filter(self, record: logging.LogRecord) -> bool:
        record.service = self.service_name
        return True


class RequestContextFilter(logging.Filter):
    """Copies the current request and correlation IDs onto the record.

    Must run in the thread that created the record: context variables are
    per task and thread, so the background writer thread can't read them. It
    therefore sits on the queue handler, and never overwrites values that are
    already set (the console handler runs it again, in the writer thread).
    """

    def filter(self, record: logging.LogRecord) -> bool:
        if not hasattr(record, "request_id"):
            record.request_id = request_id_var.get()
            record.correlation_id = correlation_id_var.get()
        record.request_ref = record.request_id[:8] if record.request_id else "-"
        return True


class RedactingFormatter(logging.Formatter):
    """The text format, with credentials masked."""

    def format(self, record: logging.LogRecord) -> str:
        return redact_text(super().format(record))


class JsonFormatter(logging.Formatter):
    """One JSON object per record."""

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "timestamp": datetime.fromtimestamp(record.created, UTC).isoformat(timespec="milliseconds")
            .replace("+00:00", "Z"),
            "level": record.levelname,
            "service": getattr(record, "service", None),
            "logger": record.name,
            "message": redact_text(record.getMessage()),
        }
        for key in ("request_id", "correlation_id"):
            if value := getattr(record, key, None):
                payload[key] = value
        extras = {
            key: value for key, value in record.__dict__.items()
            if key not in _RECORD_ATTRIBUTES and key not in payload and not key.startswith("_")
        }
        payload.update(redact(extras))
        exc_text = record.exc_text
        if record.exc_info and not exc_text:
            exc_text = self.formatException(record.exc_info)
        if exc_text:
            payload["exception"] = redact_text(exc_text)
        if record.stack_info:
            payload["stack"] = redact_text(self.formatStack(record.stack_info))
        return json.dumps(payload, default=str, ensure_ascii=False)


def build_logging_config(
    service_name: str, level: str, log_format: Literal["json", "text"] = "text"
) -> dict[str, Any]:
    """Return a ``logging.config.dictConfig`` mapping.

    It is also passed to ``uvicorn.run`` so Uvicorn's own startup messages use
    the same format.
    """
    return {
        "version": 1,
        "disable_existing_loggers": False,
        "filters": {
            "service_name": {"()": ServiceNameFilter, "service_name": service_name},
            "request_context": {"()": RequestContextFilter},
        },
        "formatters": {
            "text": {"()": RedactingFormatter, "format": LOG_FORMAT, "datefmt": DATE_FORMAT},
            "json": {"()": JsonFormatter},
        },
        "handlers": {
            "console": {
                "class": "logging.StreamHandler",
                "stream": "ext://sys.stdout",
                "formatter": log_format,
                "filters": ["service_name", "request_context"],
            },
        },
        "root": {"level": level, "handlers": ["console"]},
        "loggers": {
            **{name: {"handlers": [], "level": level, "propagate": True} for name in _UVICORN_LOGGERS},
            **{name: {"handlers": [], "level": "WARNING", "propagate": False} for name in _DISABLED_LOGGERS},
            **{name: {"handlers": [], "level": "WARNING", "propagate": True} for name in _QUIET_LIBRARY_LOGGERS},
        },
    }


class DroppingQueueHandler(logging.handlers.QueueHandler):
    """Hands records to a background thread; never blocks the caller.

    Writing a log line is synchronous I/O. In an async server, a slow or
    blocked stdout (a stuck log collector, a full pipe) would freeze the
    event loop and every request on it. This was observed in this project:
    an integration test that never drained its child processes' stdout pipe
    made the gateway hang once enough log lines had been written. The queue is
    bounded: if the writer can't keep up, new records are dropped and counted
    rather than blocking or growing memory without limit.
    """

    dropped = 0

    def prepare(self, record: logging.LogRecord) -> logging.LogRecord:
        """Freeze the record for the writer thread, keeping its structure.

        The standard implementation formats the whole record (traceback
        included) into ``msg`` here, which would flatten JSON output. Instead,
        the message arguments are merged now (they may be mutable objects that
        change later) and the traceback is rendered to text, but the extra
        fields and the exception stay separate.
        """
        record = copy.copy(record)
        record.msg = record.getMessage()
        record.args = None
        if record.exc_info:
            record.exc_text = record.exc_text or _TRACEBACK_FORMATTER.formatException(record.exc_info)
            record.exc_info = None
        return record

    def enqueue(self, record: logging.LogRecord) -> None:
        try:
            self.queue.put_nowait(record)
        except queue.Full:
            DroppingQueueHandler.dropped += 1


_TRACEBACK_FORMATTER = logging.Formatter()
_listener: logging.handlers.QueueListener | None = None
LOG_QUEUE_SIZE = 10_000


def _stop_listener() -> None:
    global _listener
    if _listener is not None:
        _listener.stop()  # flushes everything still queued
        _listener = None


def configure_logging(
    service_name: str, level: str, *, log_format: Literal["json", "text"] = "text", background: bool = True
) -> None:
    """Apply the logging configuration to the running process.

    With ``background`` (the default), the real handlers run in a
    ``QueueListener`` thread and the application only enqueues records.
    """
    global _listener
    logging.config.dictConfig(build_logging_config(service_name, level, log_format))
    if not background:
        return
    root = logging.getLogger()
    handlers = list(root.handlers)
    _stop_listener()
    log_queue: queue.Queue[logging.LogRecord] = queue.Queue(maxsize=LOG_QUEUE_SIZE)
    queue_handler = DroppingQueueHandler(log_queue)
    queue_handler.addFilter(RequestContextFilter())  # in the caller's thread, where the context lives
    root.handlers = [queue_handler]
    _listener = logging.handlers.QueueListener(log_queue, *handlers, respect_handler_level=True)
    _listener.start()


atexit.register(_stop_listener)
