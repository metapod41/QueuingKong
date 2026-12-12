"""Producer and consumer as separate processes over a real Redis (Brick 10).

The gateway process accepts a submission over HTTP; a separate
``python -m job_queue consume`` process receives it from Redis, logs it with
the submitting request's correlation ID, quarantines a malformed entry, and
leaves a failing task pending, which a restarted consumer (same name) then
receives again.
"""

import json
import os
import subprocess
import sys
import uuid
from pathlib import Path

import httpx
import pytest
import redis as sync_redis

from conftest import REAL_REDIS, REAL_REDIS_URL
from test_processes import PROJECT_ROOT, _free_port, _wait_for_health

pytestmark = [pytest.mark.integration, pytest.mark.redis]


def _run_consumer(env: dict, log: Path, max_messages: int) -> list[dict]:
    with log.open("w") as out:
        result = subprocess.run(
            [sys.executable, "-m", "job_queue", "--log-format", "json", "consume", "default",
             "--name", "it-worker", "--max", str(max_messages)],
            cwd=PROJECT_ROOT, env=env, stdout=out, stderr=subprocess.STDOUT, timeout=60,
        )
    lines = [json.loads(line) for line in log.read_text().splitlines() if line.startswith("{")]
    assert result.returncode == 0, log.read_text()
    return lines


def test_gateway_produces_and_a_separate_process_consumes(tmp_path: Path) -> None:
    if not REAL_REDIS:
        pytest.skip(f"no Redis at {REAL_REDIS_URL}")
    prefix = f"qkit:{uuid.uuid4().hex[:8]}"
    port = _free_port()
    env = os.environ | {
        "GATEWAY_PORT": str(port), "GATEWAY_ENVIRONMENT": "development", "GATEWAY_LOG_LEVEL": "WARNING",
        "GATEWAY_JWT_SECRET_KEY": "integration-test-signing-key-0123456789",
        "GATEWAY_BOOTSTRAP_ADMIN_USERNAME": "root", "GATEWAY_BOOTSTRAP_ADMIN_PASSWORD": "integration-pass-01",
        "GATEWAY_REDIS_URL": REAL_REDIS_URL, "GATEWAY_HEALTH_CHECK_ENABLED": "false",
        "QUEUE_REDIS_URL": REAL_REDIS_URL, "QUEUE_KEY_PREFIX": prefix, "QUEUE_READ_BLOCK_MS": "200",
    }
    env.pop("GATEWAY_DATABASE_URL", None)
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

        def submit(task: str, payload: dict) -> httpx.Response:
            return httpx.post(f"{base}/queues/default/messages", json={"task": task, "payload": payload},
                              headers=auth | {"X-Correlation-ID": "proc-1"})

        echo = submit("demo.echo", {"text": "hello from the gateway"})
        assert echo.status_code == 202, echo.text
        redis.xadd(f"{prefix}:{{default}}", {"v": "1", "body": "{broken"})  # a misbehaving producer
        assert submit("demo.fail", {}).status_code == 202

        lines = _run_consumer(env, tmp_path / "consumer-1.log", max_messages=3)
        [echoed] = [line for line in lines if line["message"].startswith("demo.echo")]
        assert "hello from the gateway" in echoed["message"]
        assert echoed["correlation_id"] == "proc-1"  # the gateway request and the job share a trace
        assert any("Quarantined malformed message" in line["message"] for line in lines)
        [failed] = [line for line in lines if "left pending" in line["message"]]
        assert "demo.fail always fails" in failed["exception"]

        stats = httpx.get(f"{base}/admin/queues/default", headers=auth).json()
        assert (stats["length"], stats["pending"], stats["malformed"]) == (1, 1, 1)

        # Restarting under the same name redelivers the unacknowledged message.
        lines = _run_consumer(env, tmp_path / "consumer-2.log", max_messages=1)
        assert any("Recovered" in line["message"] or "left pending" in line["message"] for line in lines)
        [pending] = httpx.get(f"{base}/admin/queues/default/pending", headers=auth).json()
        assert (pending["consumer"], pending["deliveries"]) == ("it-worker", 2)
    finally:
        gateway.terminate()
        gateway.wait(10)
        for key in redis.scan_iter(match=f"{prefix}:*"):
            redis.delete(key)
        redis.close()
