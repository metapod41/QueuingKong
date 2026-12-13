"""Gateway and worker as separate processes, sharing PostgreSQL and Redis (Bricks 10-11).

The gateway process records and queues jobs submitted over HTTP; a separate
``python -m job_queue worker`` process runs them by priority, records each
outcome in PostgreSQL, and quarantines a message that has no job record. The
gateway then reports the results it never ran itself.
"""

import asyncio
import json
import os
import subprocess
import sys
import uuid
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


def test_gateway_queues_jobs_and_a_separate_worker_runs_them(tmp_path: Path) -> None:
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
    }
    gateway_log = tmp_path / "gateway.log"
    with gateway_log.open("w") as out:
        gateway = subprocess.Popen([sys.executable, "-m", "gateway.main"], cwd=PROJECT_ROOT, env=env,
                                   stdout=out, stderr=subprocess.STDOUT)
    redis = sync_redis.Redis.from_url(REAL_REDIS_URL)
    try:
        base = f"http://127.0.0.1:{port}"
        _wait_for_health(f"{base}/health", gateway, gateway_log)
        token = httpx.post(f"{base}/auth/token", json={"username": "root", "password": "integration-pass-01"}).json()
        auth = {"Authorization": f"Bearer {token['access_token']}"}

        def submit(task: str, payload: dict, priority: str | None = None) -> dict:
            body = {"task": task, "payload": payload} | ({"priority": priority} if priority else {})
            response = httpx.post(f"{base}/jobs", json=body, headers=auth | {"X-Correlation-ID": "proc-1"})
            assert response.status_code == 202, response.text
            return response.json()

        echo = submit("demo.echo", {"text": "hello from the gateway"})
        failing = submit("demo.fail", {"message": "boom"})
        urgent = submit("demo.word_count", {"text": "to be or not to be"}, priority="high")
        # A message no job record backs (a misbehaving producer): quarantined, not run.
        redis.xadd(f"{prefix}:{{default}}", {"v": "1", "body": json.dumps({
            "id": uuid.uuid4().hex, "task": "demo.echo", "payload": {"text": "x"}, "queue": "default",
            "created_at": "2026-12-13T10:00:00Z"})})

        worker_log = tmp_path / "worker.log"
        with worker_log.open("w") as out:
            result = subprocess.run(
                [sys.executable, "-m", "job_queue", "--log-format", "json", "worker", "--name", "it-worker",
                 "--max", "4"],
                cwd=PROJECT_ROOT, env=env, stdout=out, stderr=subprocess.STDOUT, timeout=60,
            )
        assert result.returncode == 0, worker_log.read_text()

        def job(job_id: str) -> dict:
            return httpx.get(f"{base}/jobs/{job_id}", headers=auth).json()

        done, failed, counted = job(echo["id"]), job(failing["id"]), job(urgent["id"])
        assert (done["status"], done["result"], done["worker"]) == ("completed", {"echo": "hello from the gateway"},
                                                                    "it-worker")
        assert (failed["status"], failed["error"]["message"]) == ("failed", "boom")
        assert counted["status"] == "completed" and counted["result"]["words"] == 6
        assert counted["started_at"] < done["started_at"]  # the high-priority job ran first

        lines = [json.loads(line) for line in worker_log.read_text().splitlines() if line.startswith("{")]
        [echoed] = [line for line in lines if line["message"].startswith("demo.echo:")]
        assert echoed["correlation_id"] == "proc-1"  # the HTTP request and the job share a trace

        stats = httpx.get(f"{base}/admin/jobs/stats", headers=auth).json()
        assert stats["by_status"] == {"pending": 0, "running": 0, "completed": 2, "failed": 1}
        [malformed] = httpx.get(f"{base}/admin/queues/default/malformed", headers=auth).json()
        assert malformed["reason"] == "unknown_job"
    finally:
        gateway.terminate()
        gateway.wait(10)
        for key in redis.scan_iter(match=f"{prefix}:*"):
            redis.delete(key)
        redis.close()
