"""Environment-driven configuration shared by all QueuingKong applications.

Every application defines a subclass of :class:`BaseServiceSettings` with its
own ``env_prefix`` (for example ``GATEWAY_``), so one ``.env`` file can hold the
configuration for every process without the values colliding.

Precedence (highest first): real environment variables, the ``.env`` file,
the defaults declared on the class.
"""

from pathlib import Path
from typing import Annotated, Literal

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

PROJECT_ROOT = Path(__file__).resolve().parent.parent
ENV_FILE = PROJECT_ROOT / ".env"

Environment = Literal["development", "testing", "staging", "production"]
LogLevel = Literal["CRITICAL", "ERROR", "WARNING", "INFO", "DEBUG"]
LogFormat = Literal["auto", "json", "text"]

# The constraint is part of the type, not of a Field() default, because a
# subclass that redeclares ``port: int = 8001`` replaces the parent's field
# definition entirely and would silently drop the bounds. Subclasses declare
# ``port: Port = 8001`` and keep them.
Port = Annotated[int, Field(ge=1, le=65535)]


class BaseServiceSettings(BaseSettings):
    """Settings every QueuingKong process needs.

    The ``.env`` path is absolute so the file is found no matter which
    directory the process is started from.
    """

    model_config = SettingsConfigDict(
        env_file=ENV_FILE,
        env_file_encoding="utf-8",
        extra="ignore",  # the shared .env holds other services' keys too
        # Validation errors would otherwise echo the raw input, secrets
        # included (SecretStr only masks values *after* validation succeeds),
        # into startup logs and CI output.
        hide_input_in_errors=True,
    )

    service_name: str
    environment: Environment = "development"
    host: str = "127.0.0.1"
    port: Port = 8000
    log_level: LogLevel = "INFO"
    reload: bool = False
    # On SIGTERM, stop accepting connections but let in-flight requests finish
    # for up to this long before shutting down (zero-downtime deploys).
    graceful_shutdown_seconds: float = Field(default=30.0, ge=0, le=600)
    # "json": one JSON object per line, for log collectors. "text": readable
    # columns for a terminal. "auto": text in development and testing, JSON in
    # staging and production.
    log_format: LogFormat = "auto"
    # One structured line per HTTP request (method, path, status, duration...).
    access_log_enabled: bool = True

    @field_validator("log_level", mode="before")
    @classmethod
    def _normalise_log_level(cls, value: object) -> object:
        return value.upper() if isinstance(value, str) else value

    @field_validator("log_format", mode="before")
    @classmethod
    def _normalise_log_format(cls, value: object) -> object:
        return value.lower() if isinstance(value, str) else value

    @property
    def is_production(self) -> bool:
        return self.environment == "production"

    @property
    def effective_log_format(self) -> Literal["json", "text"]:
        if self.log_format != "auto":
            return self.log_format
        return "text" if self.environment in ("development", "testing") else "json"
