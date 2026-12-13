"""Admin inspection of the job queue through the gateway (Brick 10, lanes since Brick 11)."""

import fakeredis

from job_queue.config import QueueSettings


def _deliver_one(client, name: str = "c1", priority: str = "normal"):
    """Deliver one message to a consumer without acknowledging it (makes it pending)."""
    broker = client.app.state.jobs.broker
    return client.portal.call(lambda: broker.read_new("default", name, count=1, block_ms=None, priority=priority))


def test_admin_inspection_endpoints(make_gateway) -> None:
    client = make_gateway(queue_settings=QueueSettings(_env_file=None, queues=["default", "reports"]))
    for n in range(3):
        assert client.post("/jobs", json={"task": "demo.echo", "payload": {"text": str(n)}}).status_code == 202
    assert client.post("/jobs", json={"task": "demo.echo", "payload": {"text": "urgent"}, "priority": "high"}).status_code == 202
    _deliver_one(client)

    lanes = [(q["queue"], q["priority"], q["length"], q["waiting"], q["pending"]) for q in client.get("/admin/queues").json()]
    assert lanes == [
        ("default", "high", 1, 1, 0), ("default", "normal", 3, 2, 1), ("default", "low", 0, 0, 0),
        ("reports", "high", 0, 0, 0), ("reports", "normal", 0, 0, 0), ("reports", "low", 0, 0, 0),
    ]
    stats = client.get("/admin/queues/default").json()
    assert stats["priority"] == "normal" and stats["consumers"][0]["name"] == "c1"
    assert client.get("/admin/queues/default", params={"priority": "high"}).json()["length"] == 1

    [pending] = client.get("/admin/queues/default/pending").json()
    assert pending["consumer"] == "c1" and pending["deliveries"] == 1

    states = [m["state"] for m in client.get("/admin/queues/default/messages", params={"count": 2}).json()]
    assert states == ["pending", "waiting"]
    [urgent] = client.get("/admin/queues/default/messages", params={"priority": "high"}).json()
    assert urgent["message"]["payload"] == {"text": "urgent"}
    assert client.get("/admin/queues/default/malformed").json() == []
    assert client.get("/admin/queues/nope").status_code == 404
    assert client.get("/admin/queues/default", params={"priority": "urgent"}).status_code == 422
    assert client.get("/admin/queues/default/messages", params={"count": 0}).status_code == 422


def test_inspection_requires_admin(make_gateway) -> None:
    client = make_gateway(as_admin=False)
    assert client.get("/admin/queues").status_code == 401


def test_an_unreachable_queue_redis_answers_503(make_gateway) -> None:
    server = fakeredis.FakeServer()
    server.connected = False  # every command fails with a connection error
    client = make_gateway(queue_redis_client=fakeredis.FakeAsyncRedis(server=server))
    assert client.get("/admin/queues/default").status_code == 503
    assert client.get("/health").status_code == 200  # the rest of the gateway is unaffected
