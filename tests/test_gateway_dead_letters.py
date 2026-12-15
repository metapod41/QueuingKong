"""Failure history and dead-letter management through the API (Brick 13)."""

import pytest

from conftest import login
from job_queue.config import QueueSettings
from test_gateway_jobs import _run_worker

ALICE = {"username": "alice", "password": "wonderland-key-01"}


def _fail(client, message: str = "boom", **kwargs) -> str:
    job = client.post("/jobs", json={"task": "demo.fail", "payload": {"message": message}}, **kwargs).json()
    _run_worker(client)
    return job["id"]


def _audit(client) -> list[tuple]:
    return [(e.action, e.target_id, e.details) for e in client.app.state.storage.audit.events
            if e.action.startswith("job.")]


def test_failed_jobs_can_be_inspected_and_requeued(make_gateway) -> None:
    client = make_gateway()
    job_id = _fail(client, "payment provider rejected it")
    [dead] = client.get("/admin/dead-letters").json()["items"]
    assert dead["id"] == job_id and dead["dead_lettered_at"] and dead["failures"] == dead["max_attempts"] == 1
    [failure] = client.get(f"/jobs/{job_id}/failures").json()
    assert (failure["attempt"], failure["type"], failure["message"], failure["retry_at"]) == (
        1, "RuntimeError", "payment provider rejected it", None)

    response = client.post(f"/admin/dead-letters/{job_id}/requeue", json={"payload": {"message": "still broken"}})
    assert response.status_code == 202
    assert (response.json()["status"], response.json()["requeues"]) == ("pending", 1)
    assert client.get("/admin/dead-letters").json()["items"] == []
    _run_worker(client)  # fails again: back in the queue
    assert [f["round"] for f in client.get(f"/jobs/{job_id}/failures").json()] == [0, 1]
    assert _audit(client) == [("job.requeue", job_id, {"task": "demo.fail", "payload_changed": True})]
    assert client.post(f"/admin/dead-letters/{job_id}/requeue").status_code == 202  # no body: same payload


def test_requeue_errors_change_nothing(make_gateway) -> None:
    client = make_gateway()
    job_id = _fail(client)
    bad = client.post(f"/admin/dead-letters/{job_id}/requeue", json={"payload": {"message": ["hunter2"]}})
    assert bad.status_code == 422 and "hunter2" not in bad.text
    assert len(client.get("/admin/dead-letters").json()["items"]) == 1
    pending = client.post("/jobs", json={"task": "demo.echo", "payload": {"text": "x"}}).json()["id"]
    assert client.post(f"/admin/dead-letters/{pending}/requeue").status_code == 409
    assert client.post(f"/admin/dead-letters/{'0' * 32}/requeue").status_code == 404
    assert _audit(client) == []


def test_a_full_queue_keeps_the_job_dead_lettered(make_gateway) -> None:
    client = make_gateway(queue_settings=QueueSettings(_env_file=None, max_length=1))
    job_id = _fail(client)
    client.post("/jobs", json={"task": "demo.echo", "payload": {"text": "fills the lane"}})
    assert client.post(f"/admin/dead-letters/{job_id}/requeue").status_code == 503
    assert [j["id"] for j in client.get("/admin/dead-letters").json()["items"]] == [job_id]


def test_bulk_requeue_needs_a_filter(make_gateway) -> None:
    client = make_gateway()
    ids = [_fail(client, str(n)) for n in range(3)]
    assert client.post("/admin/dead-letters/requeue", json={}).status_code == 422
    assert client.post("/admin/dead-letters/requeue", json={"task": "demo.fail", "limit": 0}).status_code == 422
    assert client.post("/admin/dead-letters/requeue", json={"error_type": "KeyError"}).json()["requeued"] == []
    [group] = client.get("/admin/dead-letters/stats").json()
    assert (group["task"], group["error_type"], group["count"]) == ("demo.fail", "RuntimeError", 3)
    result = client.post("/admin/dead-letters/requeue", json={"task": "demo.fail", "error_type": "RuntimeError"})
    assert result.status_code == 202 and result.json()["skipped"] == {}
    assert sorted(result.json()["requeued"]) == sorted(ids)
    assert _audit(client)[-1][2] == {"error_type": "RuntimeError", "requeued": 3, "skipped": 0}


def test_discarding(make_gateway) -> None:
    client = make_gateway()
    job_id = _fail(client)
    assert client.delete(f"/admin/dead-letters/{job_id}").status_code == 204
    assert client.delete(f"/admin/dead-letters/{job_id}").status_code == 404
    assert client.get(f"/jobs/{job_id}").json()["status"] == "failed"  # the record stays
    assert _audit(client) == [("job.discard", job_id, {"task": "demo.fail"})]


def test_retrying_jobs_show_when_they_run_next(make_gateway) -> None:
    client = make_gateway()
    job_id = client.post("/jobs", json={"task": "demo.flaky"}).json()["id"]
    _run_worker(client)
    job = client.get(f"/jobs/{job_id}").json()
    assert (job["status"], job["failures"], job["max_attempts"]) == ("retrying", 1, 4) and job["next_attempt_at"]
    [delayed] = client.get("/admin/queues/default/delayed").json()
    assert delayed["message"]["id"] == job_id
    assert client.get("/admin/queues/default").json()["delayed"] == 1


def test_access(make_gateway) -> None:
    client = make_gateway(as_admin=False)
    client.post("/auth/register", json=ALICE)
    alice = login(client, **ALICE)
    job_id = _fail(client, headers=alice)
    assert len(client.get(f"/jobs/{job_id}/failures", headers=alice).json()) == 1  # her own job
    client.post("/auth/register", json={"username": "bob", "password": "builder-key-0001"})
    bob = login(client, "bob", "builder-key-0001")
    assert client.get(f"/jobs/{job_id}/failures", headers=bob).status_code == 404
    for method, path in (("GET", ""), ("GET", "/stats"), ("POST", f"/{job_id}/requeue"), ("DELETE", f"/{job_id}")):
        assert client.request(method, f"/admin/dead-letters{path}", headers=alice).status_code == 403


@pytest.mark.parametrize(("task", "attempts"), [("demo.fail", 1), ("demo.flaky", 4), ("demo.echo", 3)])
def test_tasks_list_their_attempts(make_gateway, task, attempts) -> None:
    tasks = {t["name"]: t for t in make_gateway().get("/tasks").json()}
    assert tasks[task]["max_attempts"] == attempts
