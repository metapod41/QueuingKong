"""Runs an application under Uvicorn using its settings."""

import uvicorn

from core.config import BaseServiceSettings
from core.logging import build_logging_config


def run_server(app_import_path: str, settings: BaseServiceSettings) -> None:
    """Start Uvicorn for ``app_import_path`` (e.g. ``"gateway.main:app"``).

    An import string rather than an app object is required for ``reload`` to
    work, because Uvicorn re-imports the module in a fresh process on change.
    """
    uvicorn.run(
        app_import_path,
        host=settings.host,
        port=settings.port,
        reload=settings.reload,
        log_config=build_logging_config(settings.service_name, settings.log_level, settings.effective_log_format),
        access_log=False,  # replaced by RequestContextMiddleware's structured access log
        timeout_graceful_shutdown=settings.graceful_shutdown_seconds,
    )
