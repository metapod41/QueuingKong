"""Worker management API (Brick 12), with simulated workers in the registry."""

import os
import time
from datetime import UTC, datetime

import fakeredis

from conftest import login
from job_queue.config import QueueSettings
from job_queue.workers import WorkerInfo

ALICE = {"username": "alice", "password": "wonderland-key-01"}
FAST = {"worker_heartbeat_seconds": 0.05, "worker_stale_after_seconds": 0.2, "worker_record_ttl_seconds": 30}


def _beat(client, worker_id: str, **fields) -> None:
    info = WorkerInfo(
        id=worker_id, hostname="host-a", pid=os.getpid(), queue="default", priorities=["high", "normal", "low"],
        concurrency=4, state="running", active=1, active_jobs=["0" * 32], completed=7, failed=1,
        started_at=datetime.now(UTC), version="test",
    ).model_copy(update=fields)
    client.portal.call(client.app.state.worker_registry.heartbeat, info)


def _audit(client) -> list[tuple[str, str | None]]:
    return [(e.action, e.target_id) for e in client.app.state.storage.audit.events]


def test_list_and_inspect_workers(make_gateway) -> None:
    client = make_gateway()
    _beat(client, "host-a-1")
    _beat(client, "host-a-2", state="paused", active=0, active_jobs=[])
    workers = client.get("/admin/workers").json()
    assert [(w["id"], w["state"], w["health"]) for w in workers] == [
        ("host-a-1", "running", "healthy"), ("host-a-2", "paused", "healthy")]
    one = client.get("/admin/workers/host-a-1").json()
    assert (one["concurrency"], one["active"], one["completed"], one["failed"]) == (4, 1, 7, 1)
    assert one["heartbeat_age_seconds"] < 5
    assert client.get("/admin/workers/nobody").status_code == 404
    assert client.get("/admin/workers/bad%20name!").status_code == 422  # not a valid worker id


def test_commands_are_queued_for_the_worker_and_audited(make_gateway) -> None:
    client = make_gateway()
    _beat(client, "w1")
    for command in ("pause", "resume", "drain"):
        response = client.post(f"/admin/workers/w1/{command}")
        assert response.status_code == 202
        assert response.json() == {"worker": "w1", "command": command, "applies_within_seconds": 5.0}
        taken = client.portal.call(client.app.state.worker_registry.take_command, "w1")
        assert taken == command  # what the worker reads on its next heartbeat
    assert _audit(client)[-3:] == [("worker.pause", "w1"), ("worker.resume", "w1"), ("worker.drain", "w1")]
    assert client.post("/admin/workers/w1/explode").status_code == 422
    assert client.post("/admin/workers/ghost/drain").status_code == 404


def test_stale_workers_cant_be_commanded_but_can_be_removed(make_gateway) -> None:
    client = make_gateway(queue_settings=QueueSettings(_env_file=None, **FAST))
    _beat(client, "alive")
    _beat(client, "dead")
    time.sleep(0.3)  # longer than the stale threshold
    _beat(client, "alive")
    health = {w["id"]: w["health"] for w in client.get("/admin/workers").json()}
    assert health == {"alive": "healthy", "dead": "stale"}

    assert client.post("/admin/workers/dead/drain").status_code == 409
    assert client.delete("/admin/workers/alive").status_code == 409  # drain a live worker instead
    assert client.delete("/admin/workers/dead").status_code == 204
    assert [w["id"] for w in client.get("/admin/workers").json()] == ["alive"]
    assert ("worker.remove", "dead") in _audit(client)


def test_worker_management_requires_admin(make_gateway) -> None:
    client = make_gateway(as_admin=False)
    client.post("/auth/register", json=ALICE)
    alice = login(client, **ALICE)
    assert client.get("/admin/workers", headers=alice).status_code == 403
    assert client.post("/admin/workers/w1/drain", headers=alice).status_code == 403


def test_registry_outage_answers_503(make_gateway) -> None:
    server = fakeredis.FakeServer()
    server.connected = False
    client = make_gateway(queue_redis_client=fakeredis.FakeAsyncRedis(server=server))
    assert client.get("/admin/workers").status_code == 503
