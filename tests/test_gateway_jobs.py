"""The job API through the gateway (Brick 11), with an in-process runner as the worker."""

import fakeredis
import pytest

from conftest import ADMIN_PASSWORD, ADMIN_USERNAME, login
from job_queue.config import QueueSettings
from job_queue.registry import TaskRegistry
from job_queue.runner import JobRunner

ALICE = {"username": "alice", "password": "wonderland-key-01"}
BOB = {"username": "bob", "password": "builder-key-0001"}


def _run_worker(client) -> None:
    """Process everything queued, like a worker process would."""
    state = client.app.state
    runner = JobRunner(state.jobs.broker, state.jobs.store, state.jobs.registry, name="test-worker")

    async def drain() -> None:
        while await runner.run_once():
            pass

    client.portal.call(drain)


def _users(client) -> tuple[dict, dict]:
    for user in (ALICE, BOB):
        client.post("/auth/register", json=user)
    return login(client, **ALICE), login(client, **BOB)


def test_submit_run_and_follow_a_job(make_gateway) -> None:
    client = make_gateway()
    response = client.post("/jobs", json={"task": "demo.echo", "payload": {"text": "hello"}},
                           headers={"X-Correlation-ID": "order-9"})
    assert response.status_code == 202, response.text
    job = response.json()
    assert response.headers["location"] == f"/jobs/{job['id']}"
    assert (job["status"], job["task"], job["queue"], job["priority"], job["attempts"]) == (
        "pending", "demo.echo", "default", "normal", 0)
    assert job["correlation_id"] == "order-9" and job["submitted_by"] == client.get("/auth/me").json()["id"]

    _run_worker(client)
    done = client.get(f"/jobs/{job['id']}").json()
    assert (done["status"], done["result"], done["attempts"], done["worker"]) == (
        "completed", {"echo": "hello"}, 1, "test-worker")
    assert done["duration_ms"] is not None and done["error"] is None


def test_failed_jobs_report_their_error(make_gateway) -> None:
    client = make_gateway()
    job = client.post("/jobs", json={"task": "demo.fail", "payload": {"message": "card declined"}}).json()
    _run_worker(client)
    failed = client.get(f"/jobs/{job['id']}").json()
    assert failed["status"] == "failed"
    assert (failed["error"]["type"], failed["error"]["message"]) == ("RuntimeError", "card declined")


def test_tasks_are_discoverable_with_their_schemas(make_gateway) -> None:
    client = make_gateway()
    tasks = {t["name"]: t for t in client.get("/tasks").json()}
    assert {"demo.echo", "demo.sleep", "demo.fail", "demo.word_count"} <= set(tasks)
    assert tasks["demo.sleep"]["priority"] == "low" and tasks["demo.sleep"]["timeout_seconds"] == 90
    assert tasks["demo.echo"]["payload_schema"]["properties"]["text"]["maxLength"] == 1000


@pytest.mark.parametrize(
    ("body", "status", "message"),
    [
        ({"task": "nope.task"}, 422, "Task 'nope.task' is not registered"),
        ({"task": "demo.echo", "payload": {}}, 422, "Invalid payload for this task"),
        ({"task": "demo.echo", "payload": {"text": "x" * 1001}}, 422, "Invalid payload for this task"),
        ({"task": "demo.echo", "payload": {"text": "hi"}, "priority": "urgent"}, 422, None),
        ({"task": "Not A Task"}, 422, None),
    ],
)
def test_invalid_submissions(make_gateway, body, status, message) -> None:
    client = make_gateway()
    response = client.post("/jobs", json=body)
    assert response.status_code == status
    if message:
        assert response.json()["error"]["message"] == message
    assert client.get("/admin/jobs").json()["items"] == []  # nothing recorded


def test_payload_errors_point_at_the_field_without_echoing_it(make_gateway) -> None:
    response = make_gateway().post("/jobs", json={"task": "demo.sleep", "payload": {"seconds": "secret-value"}})
    [detail] = response.json()["error"]["details"]
    assert detail["location"] == ["body", "payload", "seconds"]
    assert "secret-value" not in response.text


def test_users_see_only_their_own_jobs(make_gateway) -> None:
    client = make_gateway(as_admin=False)
    alice, bob = _users(client)
    job = client.post("/jobs", json={"task": "demo.echo", "payload": {"text": "mine"}}, headers=alice).json()
    client.post("/jobs", json={"task": "demo.echo", "payload": {"text": "bob's"}}, headers=bob)

    assert client.get(f"/jobs/{job['id']}", headers=alice).status_code == 200
    assert client.get(f"/jobs/{job['id']}", headers=bob).status_code == 404  # not 403: ids can't be probed
    assert [j["payload"]["text"] for j in client.get("/jobs", headers=alice).json()["items"]] == ["mine"]
    assert client.get("/admin/jobs", headers=alice).status_code == 403
    assert client.post("/jobs", json={"task": "demo.echo", "payload": {"text": "x"}}).status_code == 401


def test_job_lists_filter_and_page(make_gateway) -> None:
    client = make_gateway()
    ids = [client.post("/jobs", json={"task": "demo.echo", "payload": {"text": str(n)}}).json()["id"] for n in range(5)]
    client.post("/jobs", json={"task": "demo.fail"})
    _run_worker(client)

    page = client.get("/jobs", params={"task": "demo.echo", "limit": 3}).json()
    rest = client.get("/jobs", params={"task": "demo.echo", "before_id": page["next_before_id"]}).json()
    assert [j["id"] for j in page["items"] + rest["items"]] == list(reversed(ids))
    assert [j["task"] for j in client.get("/jobs", params={"status": "failed"}).json()["items"]] == ["demo.fail"]
    assert client.get("/jobs", params={"status": "exploded"}).status_code == 422
    assert client.get("/jobs/not-a-job-id").status_code == 422


def test_admin_job_inspection(make_gateway) -> None:
    client = make_gateway(as_admin=False)
    alice, _ = _users(client)
    job = client.post("/jobs", json={"task": "demo.echo", "payload": {"text": "a"}}, headers=alice).json()
    client.post("/jobs", json={"task": "demo.fail"}, headers=alice)
    _run_worker(client)

    root = login(client, ADMIN_USERNAME, ADMIN_PASSWORD)
    assert client.get(f"/admin/jobs/{job['id']}", headers=root).json()["status"] == "completed"
    everyone = client.get("/admin/jobs", headers=root, params={"submitted_by": job["submitted_by"]}).json()
    assert len(everyone["items"]) == 2
    stats = client.get("/admin/jobs/stats", headers=root).json()
    assert stats["by_status"] == {
        "scheduled": 0, "pending": 0, "running": 0, "retrying": 0, "completed": 1, "failed": 1, "cancelled": 0}
    assert {(c["task"], c["completed"], c["failed"]) for c in stats["by_task"]} == {("demo.echo", 1, 0), ("demo.fail", 0, 1)}
    assert client.get(f"/jobs/{job['id']}", headers=root).status_code == 200  # admins may read any job


def test_task_roles_are_enforced(make_gateway) -> None:
    registry = TaskRegistry()

    @registry.task("ops.rotate_keys", roles=["admin"])
    async def rotate(payload) -> None:
        return None

    @registry.task("demo.echo")
    async def echo(payload) -> None:
        return None

    client = make_gateway(as_admin=False, task_registry=registry)
    alice, _ = _users(client)
    assert client.post("/jobs", json={"task": "ops.rotate_keys"}, headers=alice).status_code == 403
    assert [t["name"] for t in client.get("/tasks", headers=alice).json()] == ["demo.echo"]
    root = login(client, ADMIN_USERNAME, ADMIN_PASSWORD)
    assert client.post("/jobs", json={"task": "ops.rotate_keys"}, headers=root).status_code == 202


def test_oversized_jobs_are_rejected(make_gateway) -> None:
    client = make_gateway(queue_settings=QueueSettings(_env_file=None, max_message_bytes=600))
    response = client.post("/jobs", json={"task": "demo.echo", "payload": {"text": "x" * 500}})
    assert response.status_code == 413
    response = client.post("/jobs", json={"task": "demo.word_count", "payload": {"text": "x " * 2000}})
    assert response.status_code == 413  # refused from Content-Length
    assert client.get("/admin/jobs").json()["items"] == []


def test_queue_problems_answer_503_and_leave_a_failed_record(make_gateway) -> None:
    client = make_gateway(queue_settings=QueueSettings(_env_file=None, max_length=1))
    assert client.post("/jobs", json={"task": "demo.echo", "payload": {"text": "1"}}).status_code == 202
    full = client.post("/jobs", json={"task": "demo.echo", "payload": {"text": "2"}})
    assert full.status_code == 503 and full.headers["retry-after"] == "5"
    job_id = full.json()["error"]["details"]["job_id"]
    record = client.get(f"/jobs/{job_id}").json()
    assert record["status"] == "failed" and record["error"]["type"] == "enqueue_failed"

    server = fakeredis.FakeServer()
    server.connected = False
    down = make_gateway(queue_redis_client=fakeredis.FakeAsyncRedis(server=server))
    assert down.post("/jobs", json={"task": "demo.echo", "payload": {"text": "x"}}).status_code == 503
