"""Gateway, workers and schedulers as separate processes over PostgreSQL and Redis (Bricks 10-14).

* The gateway process records and queues jobs submitted over HTTP.
* A supervisor runs two worker processes (``--processes 2``), and a third,
  independent worker runs on its own: three workers share one queue.
* Every job runs exactly once, outcomes are recorded in PostgreSQL, a message
  without a job record is quarantined, and logs keep the request's
  correlation ID.
* Two scheduler processes queue delayed and recurring jobs once each; killing one
  changes nothing. A running job is cancelled over HTTP.
* A worker killed with no chance to clean up turns "stale" in the management
  API; the supervisor's workers are drained through the API and it exits cleanly.
"""

import asyncio
import json
import os
import subprocess
import sys
import time
import uuid
from datetime import datetime, timedelta
from pathlib import Path

import httpx
import pytest
import redis as sync_redis

from conftest import POSTGRES, REAL_REDIS, REAL_REDIS_URL, _ensure_postgres_test_database
from test_processes import PROJECT_ROOT, _free_port, _wait_for_health

pytestmark = [pytest.mark.integration, pytest.mark.redis, pytest.mark.postgres]


async def _fresh_schema() -> str:
    from database.engine import create_database_engine
    from database.migrate import downgrade, upgrade

    url = await _ensure_postgres_test_database()
    engine = create_database_engine(url)
    await downgrade(engine)
    await upgrade(engine)
    await engine.dispose()
    return url


def _wait(condition, timeout: float, what: str):  # noqa: ANN001, ANN202
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = condition()
        if value:
            return value
        time.sleep(0.25)
    pytest.fail(f"timed out waiting for {what}")


def test_a_worker_fleet_shares_the_queue(tmp_path: Path) -> None:
    if not (REAL_REDIS and POSTGRES):
        pytest.skip("needs a real Redis and PostgreSQL")
    database_url = asyncio.run(_fresh_schema())
    prefix = f"qkit:{uuid.uuid4().hex[:8]}"
    port = _free_port()
    env = os.environ | {
        "GATEWAY_PORT": str(port), "GATEWAY_ENVIRONMENT": "development", "GATEWAY_LOG_LEVEL": "WARNING",
        "GATEWAY_JWT_SECRET_KEY": "integration-test-signing-key-0123456789",
        "GATEWAY_BOOTSTRAP_ADMIN_USERNAME": "root", "GATEWAY_BOOTSTRAP_ADMIN_PASSWORD": "integration-pass-01",
        "GATEWAY_REDIS_URL": REAL_REDIS_URL, "GATEWAY_HEALTH_CHECK_ENABLED": "false",
        "GATEWAY_DATABASE_URL": database_url, "QUEUE_DATABASE_URL": database_url,
        "QUEUE_REDIS_URL": REAL_REDIS_URL, "QUEUE_KEY_PREFIX": prefix, "QUEUE_READ_BLOCK_MS": "200",
        "QUEUE_WORKER_HEARTBEAT_SECONDS": "0.5", "QUEUE_WORKER_STALE_AFTER_SECONDS": "2",
        "QUEUE_WORKER_RECORD_TTL_SECONDS": "60", "QUEUE_WORKER_SHUTDOWN_TIMEOUT_SECONDS": "5",
        "QUEUE_SCHEDULER_POLL_SECONDS": "0.2", "QUEUE_SCHEDULE_MIN_INTERVAL_SECONDS": "1",
    }
    processes: list[subprocess.Popen] = []

    def start(name: str, *args: str) -> tuple[subprocess.Popen, Path]:
        log = tmp_path / f"{name}.log"
        with log.open("w") as out:
            process = subprocess.Popen([sys.executable, *args], cwd=PROJECT_ROOT, env=env, stdout=out,
                                       stderr=subprocess.STDOUT)
        processes.append(process)
        return process, log

    gateway, gateway_log = start("gateway", "-m", "gateway.main")
    redis = sync_redis.Redis.from_url(REAL_REDIS_URL)
    try:
        base = f"http://127.0.0.1:{port}"
        _wait_for_health(f"{base}/health", gateway, gateway_log)
        token = httpx.post(f"{base}/auth/token", json={"username": "root", "password": "integration-pass-01"}).json()
        auth = {"Authorization": f"Bearer {token['access_token']}"}

        def api(method: str, path: str, **kwargs) -> httpx.Response:
            return httpx.request(method, f"{base}{path}", headers=auth | kwargs.pop("headers", {}), **kwargs)

        def submit(task: str, payload: dict, priority: str | None = None) -> str:
            body = {"task": task, "payload": payload} | ({"priority": priority} if priority else {})
            response = api("POST", "/jobs", json=body, headers={"X-Correlation-ID": "proc-1"})
            assert response.status_code == 202, response.text
            return response.json()["id"]

        logs = "--log-format", "json"
        supervisor, supervisor_log = start("supervisor", "-m", "job_queue", *logs, "worker", "--name", "fleet",
                                           "--processes", "2", "--concurrency", "3")
        solo, solo_log = start("solo", "-m", "job_queue", *logs, "worker", "--name", "solo", "--concurrency", "2")
        workers = _wait(lambda: (lambda w: w if len(w) == 3 else None)(api("GET", "/admin/workers").json()),
                        30, "three registered workers")
        assert {(w["id"], w["health"], w["concurrency"]) for w in workers} == {
            ("fleet-1", "healthy", 3), ("fleet-2", "healthy", 3), ("solo", "healthy", 2)}

        echo = submit("demo.echo", {"text": "hello from the gateway"})
        failing = submit("demo.fail", {"message": "boom"})
        counted = submit("demo.word_count", {"text": "to be or not to be"}, priority="high")
        # Fails twice, is retried with backoff (by whichever worker), then succeeds.
        flaky = submit("demo.flaky", {"fail_times": 2})
        # 8 slots in total; 24 half-second jobs keep all of them busy for a while.
        sleepers = [submit("demo.sleep", {"seconds": 0.5}) for _ in range(24)]
        redis.xadd(f"{prefix}:{{default}}", {"v": "1", "body": json.dumps({
            "id": uuid.uuid4().hex, "task": "demo.echo", "payload": {"text": "x"}, "queue": "default",
            "created_at": "2026-12-13T10:00:00Z"})})

        def all_finished() -> dict | None:
            stats = api("GET", "/admin/jobs/stats").json()["by_status"]
            return stats if stats["completed"] + stats["failed"] == 28 else None

        stats = _wait(all_finished, 60, "all jobs to finish")
        assert stats == {
        "scheduled": 0, "pending": 0, "running": 0, "retrying": 0, "completed": 27, "failed": 1, "cancelled": 0}

        jobs = {job_id: api("GET", f"/jobs/{job_id}").json() for job_id in [echo, failing, counted, *sleepers]}
        assert all(job["attempts"] == 1 for job in jobs.values())  # each ran exactly once
        recovered = api("GET", f"/jobs/{flaky}").json()
        assert (recovered["status"], recovered["attempts"], recovered["result"]) == (
            "completed", 3, {"succeeded_on_attempt": 3})
        assert len(api("GET", f"/jobs/{flaky}/failures").json()) == 2
        [dead] = api("GET", "/admin/dead-letters").json()["items"]
        assert dead["id"] == failing
        assert jobs[echo]["result"] == {"echo": "hello from the gateway"}
        assert jobs[failing]["error"]["message"] == "boom"
        assert jobs[counted]["result"]["words"] == 6
        used = {job["worker"] for job in jobs.values()}
        assert used == {"fleet-1", "fleet-2", "solo"}  # every worker got a share
        # The workers' own heartbeat counters agree with the job records.
        _wait(lambda: sum(w["completed"] for w in api("GET", "/admin/workers").json()) == 27
              and sum(w["failed"] for w in api("GET", "/admin/workers").json()) == 1, 10, "heartbeat counters")
        [malformed] = api("GET", "/admin/queues/default/malformed").json()
        assert malformed["reason"] == "unknown_job"

        # Scheduling: without a scheduler, a due job waits and is reported as overdue.
        delayed = api("POST", "/jobs", json={"task": "demo.echo", "payload": {"text": "late"}, "delay_seconds": 0.5})
        _wait(lambda: api("GET", "/admin/scheduler").json()["backlog"]["overdue"] == 1, 10, "an overdue job")
        first, _ = start("scheduler-1", "-m", "job_queue", "scheduler", "--name", "scheduler-1")
        start("scheduler-2", "-m", "job_queue", "scheduler", "--name", "scheduler-2")
        _wait(lambda: api("GET", f"/jobs/{delayed.json()['id']}").json()["status"] == "completed", 30, "the delayed job")
        _wait(lambda: len(api("GET", "/admin/scheduler").json()["schedulers"]) == 2, 30, "two schedulers")
        schedule = api("POST", "/schedules", json={
            "name": "tick", "task": "demo.echo", "payload": {"text": "tick"}, "interval_seconds": 1,
            "misfire_policy": "run_all"}).json()

        def ticks() -> list[dict]:
            return [j for j in api("GET", f"/schedules/{schedule['id']}/jobs").json()["items"]
                    if j["status"] == "completed"]

        _wait(lambda: len(ticks()) >= 3, 30, "recurring jobs")
        first.kill()  # no chance to clean up; the other one carries on
        first.wait(10)
        seen = len(ticks())
        _wait(lambda: len(ticks()) >= seen + 3, 30, "recurring jobs after a scheduler died")
        assert api("DELETE", f"/schedules/{schedule['id']}").status_code == 204
        moments = sorted(datetime.fromisoformat(j["scheduled_for"]) for j in api(
            "GET", "/jobs", params={"task": "demo.echo", "limit": 200}).json()["items"]
            if j["correlation_id"] == f"schedule-{schedule['id']}")
        assert {b - a for a, b in zip(moments, moments[1:])} == {timedelta(seconds=1)}  # none lost, none doubled

        # Cancelling: the API only marks the row; the worker running the job notices.
        for task in ("demo.sleep", "demo.countdown"):  # async, and a cooperating sync task
            job_id = submit(task, {"seconds": 60})
            _wait(lambda: api("GET", f"/jobs/{job_id}").json()["status"] == "running", 10, f"{task} to start")
            assert api("POST", f"/jobs/{job_id}/cancel").status_code == 202
            _wait(lambda: api("GET", f"/jobs/{job_id}").json()["status"] == "cancelled", 10, f"{task} to stop")

        # A crash: the solo worker is killed and can't deregister. It turns stale.
        solo.kill()
        solo.wait(10)
        _wait(lambda: api("GET", "/admin/workers/solo").json().get("health") == "stale", 10, "solo to turn stale")
        assert api("DELETE", "/admin/workers/solo").status_code == 204

        # Graceful stop through the management API: both supervised workers drain,
        # exit with code 0, and the supervisor ends without restarting them.
        for name in ("fleet-1", "fleet-2"):
            assert api("POST", f"/admin/workers/{name}/drain").status_code == 202
        assert supervisor.wait(30) == 0, supervisor_log.read_text()
        assert api("GET", "/admin/workers").json() == []

        lines = [json.loads(line) for log in (supervisor_log, solo_log)
                 for line in log.read_text().splitlines() if line.startswith("{")]
        [echoed] = [line for line in lines if line["message"].startswith("demo.echo: hello")]
        assert echoed["correlation_id"] == "proc-1"  # the HTTP request and the job share a trace
    finally:
        for process in processes:
            if process.poll() is None:
                process.terminate()
                process.wait(10)
        for key in redis.scan_iter(match=f"{prefix}:*"):
            redis.delete(key)
        redis.close()
