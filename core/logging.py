"""Centralised logging configuration.

One function configures the root logger and Uvicorn's loggers with the same
handler and format, and stamps every record with the name of the service that
produced it. When several services write to one terminal, the ``service``
column tells them apart.

Brick 9 replaces the text format with structured JSON; only this module will
need to change.
"""

import logging
import logging.config
from typing import Any

LOG_FORMAT = "%(asctime)s | %(levelname)-8s | %(service)-20s | %(name)s | %(message)s"
DATE_FORMAT = "%Y-%m-%d %H:%M:%S"

# Uvicorn installs its own handlers on these loggers. We clear them and let the
# records propagate to the root handler so all output shares one format.
_UVICORN_LOGGERS = ("uvicorn", "uvicorn.error", "uvicorn.access")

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


def build_logging_config(service_name: str, level: str) -> dict[str, Any]:
    """Return a ``logging.config.dictConfig`` mapping.

    It is also passed to ``uvicorn.run`` so Uvicorn's own startup messages use
    the same format.
    """
    return {
        "version": 1,
        "disable_existing_loggers": False,
        "filters": {
            "service_name": {"()": ServiceNameFilter, "service_name": service_name},
        },
        "formatters": {
            "standard": {"format": LOG_FORMAT, "datefmt": DATE_FORMAT},
        },
        "handlers": {
            "console": {
                "class": "logging.StreamHandler",
                "stream": "ext://sys.stdout",
                "formatter": "standard",
                "filters": ["service_name"],
            },
        },
        "root": {"level": level, "handlers": ["console"]},
        "loggers": {
            **{name: {"handlers": [], "level": level, "propagate": True} for name in _UVICORN_LOGGERS},
            **{name: {"handlers": [], "level": "WARNING", "propagate": True} for name in _QUIET_LIBRARY_LOGGERS},
        },
    }


def configure_logging(service_name: str, level: str) -> None:
    """Apply the logging configuration to the running process."""
    logging.config.dictConfig(build_logging_config(service_name, level))
