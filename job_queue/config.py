"""Queue settings, shared by every producer (the gateway) and consumer process.

Read from ``QUEUE_*`` environment variables, so the gateway and every
consumer agree on key names, limits and the consumer group without
duplicating configuration.
"""

import re
from typing import Literal

from pydantic import Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from core.config import ENV_FILE
from job_queue.messages import PRIORITIES, Priority

QUEUE_NAME = re.compile(r"^[a-z][a-z0-9_-]{0,47}$")  # anchored: also used as a pydantic pattern


class QueueSettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="QUEUE_", env_file=ENV_FILE, env_file_encoding="utf-8", extra="ignore", hide_input_in_errors=True
    )

    # A separate setting from the gateway's Redis on purpose: queue data must
    # never be evicted, while a cache/rate-limit Redis may run with an eviction
    # policy. In production, point this at a Redis with `maxmemory-policy
    # noeviction` and AOF persistence. Defaults to the same local server.
    redis_url: str = "redis://127.0.0.1:6379/0"
    key_prefix: str = Field(default="qk:queue", pattern=r"^[A-Za-z0-9:_-]{1,64}$")
    # The queues producers may publish to. Consumers can read any of them.
    queues: list[str] = Field(default_factory=lambda: ["default"], min_length=1)
    consumer_group: str = Field(default="workers", pattern=r"^[A-Za-z0-9_-]{1,64}$")
    # Backpressure: publishing fails (503) once a queue holds this many
    # messages (waiting + in flight). 0 disables the limit.
    max_length: int = Field(default=100_000, ge=0, le=100_000_000)
    max_message_bytes: int = Field(default=64 * 1024, ge=256, le=4 * 1024 * 1024)
    # Consumers block on Redis for up to this long waiting for messages.
    read_block_ms: int = Field(default=5000, ge=10, le=60_000)
    read_count: int = Field(default=10, ge=1, le=1000)
    # Quarantined malformed messages kept per queue (oldest trimmed beyond it).
    malformed_max_length: int = Field(default=10_000, ge=10, le=1_000_000)
    redis_socket_timeout_seconds: float = Field(default=1.0, gt=0, le=60)
    redis_connect_timeout_seconds: float = Field(default=1.0, gt=0, le=60)

    # Job engine (Brick 11).
    # Modules imported at startup; each registers its tasks. Configuration only.
    task_modules: list[str] = Field(default_factory=lambda: ["job_queue.tasks.demo"])
    # Job records for worker processes and the CLI: the same database as
    # GATEWAY_DATABASE_URL (the gateway itself uses its own engine for it).
    # Job commands refuse to run without it.
    database_url: SecretStr | None = None
    default_task_timeout_seconds: float = Field(default=300.0, gt=0, le=86_400)
    max_result_bytes: int = Field(default=64 * 1024, ge=256, le=4 * 1024 * 1024)

    # Retries (Brick 13): defaults for tasks registered without a RetryPolicy.
    default_max_attempts: int = Field(default=3, ge=1, le=100)
    retry_base_seconds: float = Field(default=2.0, ge=0, le=3600)
    retry_max_seconds: float = Field(default=300.0, gt=0, le=86_400)
    # How often workers move due retries back into the queue.
    retry_poll_seconds: float = Field(default=1.0, gt=0, le=60)
    # A job whose worker died (or was shut down) mid-run this many times goes to
    # the dead-letter queue: it may be what kills the workers.
    max_interruptions: int = Field(default=5, ge=0, le=100)

    # Scheduling and priorities (Brick 14).
    # How often a scheduler looks for due work (the precision of scheduled times).
    scheduler_poll_seconds: float = Field(default=1.0, gt=0, le=60)
    # An occurrence at most this late still counts as on time (misfire policy "skip").
    schedule_misfire_grace_seconds: float = Field(default=60.0, ge=0, le=86_400)
    # Most jobs one schedule creates at once when catching up ("run_all").
    schedule_max_catchup: int = Field(default=100, ge=1, le=1000)
    schedule_min_interval_seconds: int = Field(default=10, ge=1, le=86_400)
    schedule_max_per_user: int = Field(default=100, ge=1, le=100_000)
    schedule_max_ahead_days: int = Field(default=366, ge=1, le=3660)  # furthest run_at / delay
    # "weighted": under load, lanes share the workers in proportion to the weights,
    # so low priority work is slow but never starves. "strict": a lane is only
    # served while every higher one is empty.
    priority_policy: Literal["weighted", "strict"] = "weighted"
    priority_weights: dict[Priority, int] = Field(default_factory=lambda: {"high": 8, "normal": 3, "low": 1})
    # How often a worker checks whether one of its running jobs should be cancelled.
    cancel_poll_seconds: float = Field(default=1.0, gt=0, le=60)

    # Workers (Brick 12).
    worker_concurrency: int = Field(default=4, ge=1, le=1000)  # jobs one worker process runs at once
    worker_heartbeat_seconds: float = Field(default=5.0, gt=0, le=300)
    # A worker that hasn't sent a heartbeat for this long is reported "stale"
    # (probably dead or frozen); its name lock expires at the same moment.
    worker_stale_after_seconds: float = Field(default=15.0, gt=0, le=3600)
    # Its registry record disappears this long after the last heartbeat.
    worker_record_ttl_seconds: float = Field(default=300.0, gt=0, le=86_400)
    # On shutdown, running jobs get this long to finish before they are cancelled.
    worker_shutdown_timeout_seconds: float = Field(default=30.0, ge=0, le=3600)

    @field_validator("queues")
    @classmethod
    def _valid_names(cls, names: list[str]) -> list[str]:
        for name in names:
            if not QUEUE_NAME.fullmatch(name):
                raise ValueError(f"invalid queue name {name!r}: use 1-48 of a-z 0-9 _ - starting with a letter")
        if len(set(names)) != len(names):
            raise ValueError("queue names must be unique")
        return names

    @field_validator("priority_weights")
    @classmethod
    def _all_lanes_weighted(cls, weights: dict[str, int]) -> dict[str, int]:
        if set(weights) != set(PRIORITIES) or any(not 1 <= w <= 1000 for w in weights.values()):
            raise ValueError("priority_weights needs a weight of 1-1000 for each of high, normal and low")
        return weights

    @field_validator("database_url", mode="before")
    @classmethod
    def _blank_is_none(cls, value: object) -> object:
        return None if isinstance(value, str) and not value.strip() else value

    @model_validator(mode="after")
    def _worker_timings(self) -> "QueueSettings":
        if self.worker_stale_after_seconds <= self.worker_heartbeat_seconds:
            raise ValueError("worker_stale_after_seconds must exceed worker_heartbeat_seconds")
        if self.worker_record_ttl_seconds < self.worker_stale_after_seconds:
            raise ValueError("worker_record_ttl_seconds must be at least worker_stale_after_seconds")
        if self.retry_base_seconds > self.retry_max_seconds:
            raise ValueError("retry_base_seconds cannot exceed retry_max_seconds")
        return self
