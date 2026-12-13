"""Runs several worker processes and keeps them alive: ``worker --processes N``.

Why processes: one Python process executes Python bytecode on one core at a
time (the GIL). Async concurrency inside a worker covers I/O-bound jobs;
CPU-bound work needs more processes.

* Children are started with the ``spawn`` method on every platform (fresh
  interpreters). ``fork`` would copy the parent's threads, event loop and open
  sockets into the child, which is unsafe.
* Each child is a full, independent worker named ``<base>-<n>``. The names
  are stable across restarts, so a restarted child resumes its predecessor's
  unacknowledged messages.
* A child that exits with code 0 stopped on purpose (drained through the API,
  for example) and isn't restarted. A child that crashes is restarted, at most
  ``max_restarts`` times in ``restart_window`` seconds, after which the
  supervisor gives up on it instead of crash-looping.
* Ctrl+C / SIGTERM (or the shared stop flag) asks every child to drain; children
  that outlive the shutdown timeout are terminated.
"""

import asyncio
import logging
import multiprocessing
import signal
import sys
import time
from collections import deque

from core.logging import configure_logging
from job_queue.serve import serve

logger = logging.getLogger(__name__)


def run_child(name: str, queue: str, concurrency: int | None, stop_flag, log_format: str, log_level: str) -> None:  # noqa: ANN001
    """Entry point of a child process (must be importable: spawn re-imports it)."""
    configure_logging("job-worker", log_level, log_format=log_format)
    code = asyncio.run(serve(name, queue=queue, concurrency=concurrency, should_stop=stop_flag.is_set))
    sys.exit(code)


class Supervisor:
    def __init__(
        self,
        base_name: str,
        processes: int,
        *,
        queue: str = "default",
        concurrency: int | None = None,
        log_format: str = "text",
        log_level: str = "INFO",
        shutdown_timeout: float = 30.0,
        max_restarts: int = 5,
        restart_window: float = 60.0,
    ) -> None:
        self.context = multiprocessing.get_context("spawn")
        self.stop_flag = self.context.Event()
        self.base_name = base_name
        self.processes = processes
        self.queue = queue
        self.concurrency = concurrency
        self.log_format = log_format
        self.log_level = log_level
        self.shutdown_timeout = shutdown_timeout
        self.max_restarts = max_restarts
        self.restart_window = restart_window
        self.children: dict[str, multiprocessing.Process] = {}
        self.restarts: dict[str, deque[float]] = {}
        self.finished: dict[str, int] = {}  # name -> final exit code

    def _start(self, name: str) -> None:
        process = self.context.Process(
            target=run_child, name=name,
            args=(name, self.queue, self.concurrency, self.stop_flag, self.log_format, self.log_level),
        )
        process.start()
        self.children[name] = process
        logger.info("Started worker process '%s' (pid %s)", name, process.pid)

    def _check(self) -> None:
        for name, process in list(self.children.items()):
            if process.is_alive():
                continue
            code = process.exitcode
            del self.children[name]
            if code == 0 or self.stop_flag.is_set():
                logger.info("Worker process '%s' exited (%s)", name, code)
                self.finished[name] = code or 0
                continue
            history = self.restarts.setdefault(name, deque())
            now = time.monotonic()
            while history and now - history[0] > self.restart_window:
                history.popleft()
            if len(history) >= self.max_restarts:
                logger.error("Worker process '%s' crashed %d times in %.0fs; not restarting it",
                             name, len(history) + 1, self.restart_window)
                self.finished[name] = code if code is not None else 1
                continue
            history.append(now)
            logger.warning("Worker process '%s' exited with code %s; restarting", name, code)
            self._start(name)

    def stop(self) -> None:
        self.stop_flag.set()

    def run(self) -> int:
        def on_signal(signum, frame) -> None:  # noqa: ANN001
            if self.stop_flag.is_set():
                raise KeyboardInterrupt
            logger.info("Supervisor received %s; draining workers", signal.Signals(signum).name)
            self.stop_flag.set()

        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                signal.signal(sig, on_signal)
            except (ValueError, OSError):
                pass
        for index in range(1, self.processes + 1):
            self._start(f"{self.base_name}-{index}")
        try:
            while self.children:
                if self.stop_flag.is_set():
                    break
                self._check()
                time.sleep(0.5)
            deadline = time.monotonic() + self.shutdown_timeout + 10
            for process in self.children.values():
                process.join(max(deadline - time.monotonic(), 0))
            for name, process in self.children.items():
                if process.is_alive():
                    logger.warning("Worker process '%s' did not stop in time; terminating it", name)
                    process.terminate()
                    process.join(5)
                self.finished[name] = process.exitcode if process.exitcode is not None else 1
        finally:
            for process in self.children.values():
                if process.is_alive():
                    process.kill()
        failed = {name: code for name, code in self.finished.items() if code != 0}
        if failed:
            logger.error("Worker processes ended with errors: %s", failed)
        return 0 if not failed else 1
