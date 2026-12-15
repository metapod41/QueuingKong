"""The task registry: which task names exist, what they accept, and what runs them.

Tasks are plain functions registered with a decorator::

    class SendEmail(BaseModel):
        to: EmailStr
        subject: str

    @task("emails.send", payload=SendEmail, queue="default", priority="high", timeout_seconds=30)
    async def send_email(payload: SendEmail, ctx: JobContext) -> dict:
        ...
        return {"message_id": "..."}

The same registry is used on both sides:

* **Submission** (the gateway) validates the payload against the task's
  Pydantic model before anything is stored or queued, so a bad request gets a
  422 with field errors instead of becoming a job that fails later.
* **Execution** (workers) looks up the function by name, validates the payload
  again (the message may come from an older producer) and calls it.

Only names are put on the queue, never code: a worker can only run functions
that its own deployment registered, whatever a message says.

Sync functions are allowed and run in a thread (``asyncio.to_thread``) so they
can't block the worker's event loop.
"""

import importlib
import inspect
import logging
import threading
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any
from uuid import UUID

from pydantic import BaseModel, ConfigDict

from job_queue.config import QueueSettings
from job_queue.messages import PRIORITIES, TASK_NAME, Priority
from job_queue.retry import RetryPolicy


class AnyPayload(BaseModel):
    """For tasks registered without a payload model: any JSON object."""

    model_config = ConfigDict(extra="allow")


class JobCancelled(Exception):
    """The task stopped because its job was cancelled."""


@dataclass(frozen=True, slots=True)
class JobContext:
    """What a running task may know about its job."""

    job_id: str
    task: str
    queue: str
    priority: Priority
    attempt: int  # 1 on the first execution, higher after a retry or redelivery
    correlation_id: str | None
    submitted_by: UUID | None
    scheduled_for: datetime | None = None  # the time this run is for (it may start later)
    _cancel: threading.Event = field(default_factory=threading.Event, repr=False, compare=False)

    @property
    def cancel_requested(self) -> bool:
        return self._cancel.is_set()

    def raise_if_cancelled(self) -> None:
        """For sync tasks: call this between steps. A thread can't be stopped from
        outside, so without it a sync task runs to the end despite a cancellation."""
        if self._cancel.is_set():
            raise JobCancelled

    @property
    def logger(self) -> logging.Logger:
        return logging.getLogger(f"tasks.{self.task}")


@dataclass(frozen=True, slots=True)
class TaskDefinition:
    name: str
    func: Callable[..., Any]
    payload_model: type[BaseModel]
    queue: str
    priority: Priority
    timeout_seconds: float | None
    roles: frozenset[str]  # empty: any authenticated caller may submit
    description: str
    wants_context: bool  # the function takes (payload, ctx) rather than (payload)
    is_async: bool
    retry: RetryPolicy | None = None  # None: the QUEUE_* defaults

    def validate_payload(self, payload: dict[str, Any]) -> BaseModel:
        """Raises pydantic.ValidationError."""
        return self.payload_model.model_validate(payload)

    def retry_policy(self, settings: QueueSettings) -> RetryPolicy:
        return self.retry or RetryPolicy(
            max_attempts=settings.default_max_attempts, base_seconds=settings.retry_base_seconds,
            max_seconds=settings.retry_max_seconds,
        )

    def schema(self) -> dict[str, Any]:
        return self.payload_model.model_json_schema()


class DuplicateTaskError(ValueError):
    pass


class UnknownTaskError(LookupError):
    def __init__(self, name: str) -> None:
        super().__init__(f"task '{name}' is not registered")
        self.name = name


class TaskRegistry:
    def __init__(self) -> None:
        self._tasks: dict[str, TaskDefinition] = {}

    def register(
        self,
        name: str,
        func: Callable[..., Any],
        *,
        payload: type[BaseModel] | None = None,
        queue: str = "default",
        priority: Priority = "normal",
        timeout_seconds: float | None = None,
        roles: Iterable[str] = (),
        retry: RetryPolicy | None = None,
        description: str | None = None,
    ) -> TaskDefinition:
        if not TASK_NAME.fullmatch(name):
            raise ValueError(f"invalid task name {name!r}: use 1-100 of a-z 0-9 _ . starting with a letter")
        if priority not in PRIORITIES:
            raise ValueError(f"invalid priority {priority!r}")
        if name in self._tasks:
            raise DuplicateTaskError(f"task '{name}' is already registered")
        if timeout_seconds is not None and timeout_seconds <= 0:
            raise ValueError("timeout_seconds must be positive")
        parameters = list(inspect.signature(func).parameters.values())
        if not 1 <= len(parameters) <= 2:
            raise TypeError(f"task '{name}' must take (payload) or (payload, ctx)")
        definition = TaskDefinition(
            name=name, func=func, payload_model=payload or AnyPayload, queue=queue, priority=priority,
            timeout_seconds=timeout_seconds, roles=frozenset(roles),
            description=description or (inspect.getdoc(func) or "").split("\n")[0],
            wants_context=len(parameters) == 2, is_async=inspect.iscoroutinefunction(func),
            retry=retry,
        )
        self._tasks[name] = definition
        return definition

    def task(self, name: str, **options: Any) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
        """Decorator form of :meth:`register`; returns the function unchanged."""

        def decorator(func: Callable[..., Any]) -> Callable[..., Any]:
            self.register(name, func, **options)
            return func

        return decorator

    def get(self, name: str) -> TaskDefinition:
        try:
            return self._tasks[name]
        except KeyError:
            raise UnknownTaskError(name) from None

    def __contains__(self, name: object) -> bool:
        return name in self._tasks

    def all(self) -> list[TaskDefinition]:
        return sorted(self._tasks.values(), key=lambda t: t.name)


# The registry used by the gateway and the worker CLI. Task modules register
# into it at import time; which modules are imported is configuration
# (QUEUE_TASK_MODULES), never user input.
default_registry = TaskRegistry()
task = default_registry.task


def load_task_modules(modules: Iterable[str]) -> None:
    for module in modules:
        importlib.import_module(module)  # importing twice is a no-op (module cache)
