"""Built-in demonstration tasks (loaded by default, see QUEUE_TASK_MODULES)."""

import asyncio
import re
import time
from collections import Counter

from pydantic import BaseModel, Field

from job_queue.registry import JobContext, task
from job_queue.retry import NO_RETRY, RetryableError, RetryPolicy


class EchoPayload(BaseModel):
    text: str = Field(max_length=1000)


class SleepPayload(BaseModel):
    seconds: float = Field(default=1.0, ge=0, le=60)


class FailPayload(BaseModel):
    message: str = Field(default="demo.fail always fails", max_length=200)


class FlakyPayload(BaseModel):
    fail_times: int = Field(default=2, ge=0, le=10)


class WordCountPayload(BaseModel):
    text: str = Field(max_length=50_000)
    top: int = Field(default=5, ge=1, le=50)


@task("demo.echo", payload=EchoPayload)
async def echo(payload: EchoPayload, ctx: JobContext) -> dict:
    """Return the text it was given."""
    ctx.logger.info("demo.echo: %s", payload.text)
    return {"echo": payload.text}


@task("demo.sleep", payload=SleepPayload, priority="low", timeout_seconds=90)
async def sleep(payload: SleepPayload) -> dict:
    """Wait for a number of seconds (without blocking the worker)."""
    await asyncio.sleep(payload.seconds)
    return {"slept_seconds": payload.seconds}


@task("demo.countdown", payload=SleepPayload, timeout_seconds=90)
def countdown(payload: SleepPayload, ctx: JobContext) -> dict:
    """Block a thread for a number of seconds, but stop when cancelled (a cooperating sync task)."""
    deadline = time.monotonic() + payload.seconds
    while (remaining := deadline - time.monotonic()) > 0:
        ctx.raise_if_cancelled()
        time.sleep(min(remaining, 0.1))
    return {"counted_seconds": payload.seconds}


@task("demo.fail", payload=FailPayload, retry=NO_RETRY)
async def fail(payload: FailPayload) -> None:
    """Always raise and never retry: goes straight to the dead-letter queue."""
    raise RuntimeError(payload.message)


@task("demo.flaky", payload=FlakyPayload, retry=RetryPolicy(max_attempts=4, base_seconds=0.5, max_seconds=5))
async def flaky(payload: FlakyPayload, ctx: JobContext) -> dict:
    """Fail the first ``fail_times`` attempts, then succeed: shows retries with backoff."""
    if ctx.attempt <= payload.fail_times:
        raise RetryableError(f"attempt {ctx.attempt} failed on purpose")
    return {"succeeded_on_attempt": ctx.attempt}


@task("demo.word_count", payload=WordCountPayload)
def word_count(payload: WordCountPayload) -> dict:
    """Count words (a sync function: runs in a thread, off the event loop)."""
    words = re.findall(r"[a-z']+", payload.text.lower())
    return {"words": len(words), "top": Counter(words).most_common(payload.top)}
