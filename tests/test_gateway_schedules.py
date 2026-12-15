"""Scheduling and cancellation through the API (Brick 14)."""

from datetime import UTC, datetime, timedelta

import fakeredis
import pytest

from conftest import ADMIN_PASSWORD, ADMIN_USERNAME, login
from job_queue.config import QueueSettings
from job_queue.registry import TaskRegistry
from job_queue.scheduler import Scheduler
from test_gateway_jobs import _run_worker, _users

ECHO = {"task": "demo.echo", "payload": {"text": "hi"}}
HOURLY = ECHO | {"name": "hourly", "cron": "0 * * * *"}


def _tick(client, ahead: timedelta = timedelta()) -> None:
    """What a scheduler process would do ``ahead`` of now."""
    state = client.app.state
    scheduler = Scheduler(state.jobs, state.schedules.store, name="s1", clock=lambda: datetime.now(UTC) + ahead)

    async def tick() -> None:
        await scheduler.tick()
        await scheduler.registry.beat(scheduler.info())

    client.portal.call(tick)


def _audit(client) -> list[tuple]:
    return [(e.action, e.target_id) for e in client.app.state.storage.audit.events
            if e.action.startswith(("schedule.", "job."))]


def test_a_delayed_job_from_submission_to_result(make_gateway) -> None:
    client = make_gateway()
    response = client.post("/jobs", json=ECHO | {"delay_seconds": 3600, "priority": "high"})
    assert response.status_code == 202, response.text
    job = response.json()
    assert (job["status"], job["priority"]) == ("scheduled", "high") and job["scheduled_for"]
    _tick(client)
    assert client.get("/admin/scheduler").json()["backlog"]["scheduled"] == 1
    _tick(client, timedelta(hours=1, seconds=1))
    _run_worker(client)
    assert client.get(f"/jobs/{job['id']}").json()["status"] == "completed"
    status = client.get("/admin/scheduler").json()
    assert status["running"] is True and status["schedulers"][0]["id"] == "s1"
    assert status["backlog"] == {"scheduled": 0, "overdue": 0, "oldest_overdue_seconds": None}


def test_run_at_understands_offsets(make_gateway) -> None:
    run_at = (datetime.now(UTC) + timedelta(days=2)).replace(microsecond=0)
    local = run_at.astimezone(tz=None).isoformat()
    job = make_gateway().post("/jobs", json=ECHO | {"run_at": local}).json()
    assert datetime.fromisoformat(job["scheduled_for"]) == run_at


@pytest.mark.parametrize(
    "when",
    [{"run_at": "2020-01-01T00:00:00Z"}, {"run_at": "2031-01-01T00:00:00"}, {"delay_seconds": -1},
     {"delay_seconds": 0}, {"delay_seconds": 1e8}, {"delay_seconds": 5, "run_at": "2031-01-01T00:00:00Z"}],
)
def test_invalid_times(make_gateway, when) -> None:
    client = make_gateway()
    assert client.post("/jobs", json=ECHO | when).status_code == 422
    assert client.get("/jobs").json()["items"] == []


def test_scheduling_works_while_redis_is_down(make_gateway) -> None:
    server = fakeredis.FakeServer()
    server.connected = False
    client = make_gateway(queue_redis_client=fakeredis.FakeAsyncRedis(server=server))
    assert client.post("/jobs", json=ECHO).status_code == 503
    assert client.post("/jobs", json=ECHO | {"delay_seconds": 60}).json()["status"] == "scheduled"
    assert client.get("/admin/scheduler").status_code == 503


def test_cancelling(make_gateway) -> None:
    client = make_gateway(as_admin=False)
    alice, bob = _users(client)
    waiting = client.post("/jobs", json=ECHO, headers=alice).json()["id"]
    assert client.post(f"/jobs/{waiting}/cancel", headers=bob).status_code == 404
    for _ in range(2):  # idempotent
        response = client.post(f"/jobs/{waiting}/cancel", headers=alice)
        assert (response.status_code, response.json()["status"]) == (200, "cancelled")
    _run_worker(client)
    assert client.get(f"/jobs/{waiting}", headers=alice).json()["attempts"] == 0

    done = client.post("/jobs", json=ECHO, headers=alice).json()["id"]
    _run_worker(client)
    assert client.post(f"/jobs/{done}/cancel", headers=alice).status_code == 409

    running = client.post("/jobs", json=ECHO, headers=alice).json()["id"]
    client.portal.call(client.app.state.jobs.store.mark_running, running, "w", datetime.now(UTC))
    assert _audit(client) == []  # your own jobs are your own business
    root = login(client, ADMIN_USERNAME, ADMIN_PASSWORD)
    response = client.post(f"/jobs/{running}/cancel", headers=root)
    assert (response.status_code, response.json()["status"]) == (202, "running")
    assert response.json()["cancel_requested_at"] and _audit(client) == [("job.cancel", running)]


def test_a_schedules_life(make_gateway) -> None:
    client = make_gateway()
    response = client.post("/schedules", json=HOURLY | {"priority": "low"})
    assert response.status_code == 201, response.text
    schedule = response.json()
    url = response.headers["location"]
    assert url == f"/schedules/{schedule['id']}"
    assert (schedule["state"], schedule["misfire_policy"], len(schedule["upcoming"])) == ("active", "run_once", 5)
    assert schedule["upcoming"][0] == schedule["next_run_at"]

    _tick(client, timedelta(hours=1))
    _run_worker(client)
    [job] = client.get(f"{url}/jobs").json()["items"]
    assert (job["status"], job["schedule_id"], job["scheduled_for"], job["priority"]) == (
        "completed", schedule["id"], schedule["next_run_at"], "low")
    tracked = client.get(url).json()
    assert (tracked["runs"], tracked["last_job_id"], tracked["last_run_at"]) == (1, job["id"], job["scheduled_for"])

    assert client.patch(url, json={"enabled": False}).json()["state"] == "paused"
    _tick(client, timedelta(hours=5))
    assert client.get(url).json()["runs"] == 1
    resumed = client.patch(url, json={"enabled": True}).json()
    assert resumed["state"] == "active" and resumed["missed"] == 0  # the pause doesn't count as missed
    changed = client.patch(url, json={"interval_seconds": 90, "name": "often"}).json()
    assert (changed["cron"], changed["interval_seconds"], changed["name"]) == (None, 90, "often")

    assert [s["name"] for s in client.get("/schedules").json()["items"]] == ["often"]
    assert client.delete(url).status_code == 204 and client.get(url).status_code == 404
    assert client.get(f"/jobs/{job['id']}").json()["schedule_id"] is None  # history is kept
    assert [action for action, _ in _audit(client)] == ["schedule.create"] + ["schedule.update"] * 3 + ["schedule.delete"]


@pytest.mark.parametrize(
    ("change", "status", "message"),
    [
        ({"cron": "61 * * * *"}, 422, "Invalid cron expression"),
        ({"cron": "0 0 30 2 *"}, 422, "never occurs"),
        ({"cron": None}, 422, "either cron or interval_seconds"),
        ({"interval_seconds": 60}, 422, "either cron or interval_seconds"),
        ({"cron": None, "interval_seconds": 5}, 422, "at least 10"),
        ({"timezone": "Mars/Olympus"}, 422, "unknown time zone"),
        ({"end_at": "2020-01-01T00:00:00Z"}, 422, "would never run"),
        ({"start_at": "2031-01-02T00:00:00Z", "end_at": "2031-01-01T00:00:00Z"}, 422, "after start_at"),
        ({"start_at": "2031-01-02T00:00:00"}, 422, None),  # no offset
        ({"task": "nope.task"}, 422, "not registered"),
        ({"payload": {}}, 422, "Invalid payload"),
        ({"mispelled": 1}, 422, None),
        ({"name": ""}, 422, None),
    ],
)
def test_invalid_schedules(make_gateway, change, status, message) -> None:
    client = make_gateway()
    response = client.post("/schedules", json=HOURLY | change)
    assert response.status_code == status, response.text
    assert message is None or message in response.json()["error"]["message"]
    assert client.get("/schedules").json()["items"] == [] and _audit(client) == []


def test_invalid_changes_leave_the_schedule_alone(make_gateway) -> None:
    client = make_gateway()
    url = client.post("/schedules", json=HOURLY).headers["location"]
    before = client.get(url).json()
    for change in ({"cron": "x"}, {"cron": None}, {"payload": {}}, {"name": None}, {"task": "demo.fail"}):
        assert client.patch(url, json=change).status_code == 422, change
    assert client.patch(url, json={}).status_code == 200
    assert client.get(url).json() == before


def test_names_are_unique_per_user_and_the_number_is_limited(make_gateway) -> None:
    client = make_gateway(as_admin=False, queue_settings=QueueSettings(_env_file=None, schedule_max_per_user=2))
    alice, bob = _users(client)
    assert client.post("/schedules", json=HOURLY, headers=alice).status_code == 201
    assert client.post("/schedules", json=HOURLY, headers=alice).status_code == 409
    assert client.post("/schedules", json=HOURLY, headers=bob).status_code == 201
    assert client.post("/schedules", json=HOURLY | {"name": "2"}, headers=alice).status_code == 201
    assert "at most 2" in client.post("/schedules", json=HOURLY | {"name": "3"}, headers=alice).text


def test_schedules_are_private(make_gateway) -> None:
    client = make_gateway(as_admin=False)
    alice, bob = _users(client)
    url = client.post("/schedules", json=HOURLY, headers=alice).headers["location"]
    for method, path in (("GET", url), ("GET", f"{url}/jobs"), ("PATCH", url), ("DELETE", url)):
        body = {"json": {"enabled": False}} if method == "PATCH" else {}
        assert client.request(method, path, headers=bob, **body).status_code == 404
    assert client.get("/schedules", headers=bob).json()["items"] == []
    for path in ("/admin/schedules", "/admin/scheduler"):
        assert client.get(path, headers=alice).status_code == 403
    assert client.get("/schedules").status_code == 401
    root = login(client, ADMIN_USERNAME, ADMIN_PASSWORD)
    assert len(client.get("/admin/schedules", headers=root).json()["items"]) == 1
    assert client.patch(url, json={"enabled": False}, headers=root).json()["state"] == "paused"


def test_scheduling_needs_the_tasks_role(make_gateway) -> None:
    registry = TaskRegistry()

    @registry.task("ops.rotate_keys", roles=["admin"])
    async def rotate(payload) -> None:
        return None

    client = make_gateway(as_admin=False, task_registry=registry)
    alice, _ = _users(client)
    body = {"name": "rotate", "task": "ops.rotate_keys", "interval_seconds": 60}
    assert client.post("/schedules", json=body, headers=alice).status_code == 403
    assert client.post("/schedules", json=body, headers=login(client, ADMIN_USERNAME, ADMIN_PASSWORD)).status_code == 201
