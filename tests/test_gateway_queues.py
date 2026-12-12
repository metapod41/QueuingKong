"""Queue submission and inspection through the gateway (Brick 10)."""

import fakeredis
import pytest

from conftest import login
from job_queue.config import QueueSettings

ALICE = {"username": "alice", "password": "wonderland-key-01"}


@pytest.fixture
def gateway(make_gateway):
    return make_gateway()


def _consume_one(client, name: str = "c1"):
    """Deliver one message to a consumer without acknowledging it (makes it pending)."""
    broker = client.app.state.queue_producer.broker
    return client.portal.call(lambda: broker.read_new("default", name, count=1, block_ms=None))


def test_submit_queues_a_message_for_consumers(gateway) -> None:
    response = gateway.post(
        "/queues/default/messages",
        json={"task": "emails.send", "payload": {"to": "a@example.com"}},
        headers={"X-Correlation-ID": "signup-7"},
    )
    assert response.status_code == 202, response.text
    body = response.json()
    assert body["queue"] == "default" and body["task"] == "emails.send"
    assert body["correlation_id"] == "signup-7" and body["message_id"] and body["stream_id"]

    [queued] = gateway.get("/admin/queues/default/messages").json()
    assert queued["state"] == "waiting" and queued["stream_id"] == body["stream_id"]
    message = queued["message"]
    assert message["payload"] == {"to": "a@example.com"} and message["correlation_id"] == "signup-7"
    me = gateway.get("/auth/me").json()
    assert message["submitted_by"] == me["id"]


def test_any_authenticated_user_may_submit_but_not_inspect(make_gateway) -> None:
    client = make_gateway(as_admin=False)
    assert client.post("/queues/default/messages", json={"task": "demo.echo"}).status_code == 401
    client.post("/auth/register", json=ALICE)
    alice = login(client, ALICE["username"], ALICE["password"])
    assert client.post("/queues/default/messages", json={"task": "demo.echo"}, headers=alice).status_code == 202
    assert client.get("/admin/queues", headers=alice).status_code == 403


@pytest.mark.parametrize(
    ("path", "body", "status"),
    [
        ("/queues/nope/messages", {"task": "demo.echo"}, 404),  # not a configured queue
        ("/queues/Bad Name/messages", {"task": "demo.echo"}, 422),
        ("/queues/default/messages", {"task": "Not A Task"}, 422),
        ("/queues/default/messages", {"task": "demo.echo", "payload": [1, 2]}, 422),
        ("/queues/default/messages", {}, 422),
    ],
)
def test_invalid_submissions_are_rejected(gateway, path, body, status) -> None:
    assert gateway.post(path, json=body).status_code == status


def test_oversized_messages_are_rejected(make_gateway) -> None:
    client = make_gateway(queue_settings=QueueSettings(_env_file=None, max_message_bytes=1000))
    # Just over the limit once encoded: caught on the encoded message.
    response = client.post("/queues/default/messages", json={"task": "demo.echo", "payload": {"b": "x" * 900}})
    assert response.status_code == 413
    # Far over the limit: refused from Content-Length before the body is parsed.
    response = client.post("/queues/default/messages", json={"task": "demo.echo", "payload": {"b": "x" * 5000}})
    assert response.status_code == 413
    assert "1000 bytes" in response.json()["error"]["message"]


def test_a_full_queue_answers_503_with_retry_after(make_gateway) -> None:
    client = make_gateway(queue_settings=QueueSettings(_env_file=None, max_length=1))
    assert client.post("/queues/default/messages", json={"task": "demo.echo"}).status_code == 202
    response = client.post("/queues/default/messages", json={"task": "demo.echo"})
    assert response.status_code == 503 and response.headers["retry-after"] == "5"
    assert "full" in response.json()["error"]["message"]


def test_an_unreachable_queue_redis_answers_503(make_gateway) -> None:
    server = fakeredis.FakeServer()
    server.connected = False  # every command fails with a connection error
    client = make_gateway(queue_redis_client=fakeredis.FakeAsyncRedis(server=server))
    response = client.post("/queues/default/messages", json={"task": "demo.echo"})
    assert response.status_code == 503 and response.json()["error"]["message"] == "Queue temporarily unavailable"
    assert client.get("/admin/queues/default").status_code == 503
    assert client.get("/health").status_code == 200  # the rest of the gateway is unaffected


def test_admin_inspection_endpoints(make_gateway) -> None:
    client = make_gateway(queue_settings=QueueSettings(_env_file=None, queues=["default", "reports"]))
    for n in range(3):
        client.post("/queues/default/messages", json={"task": "demo.echo", "payload": {"n": n}})
    _consume_one(client)

    queues = client.get("/admin/queues").json()
    assert [(q["queue"], q["length"], q["waiting"], q["pending"]) for q in queues] == [
        ("default", 3, 2, 1), ("reports", 0, 0, 0)
    ]
    stats = client.get("/admin/queues/default").json()
    assert stats["consumers"][0]["name"] == "c1" and stats["max_length"] == 100_000

    [pending] = client.get("/admin/queues/default/pending").json()
    assert pending["consumer"] == "c1" and pending["deliveries"] == 1

    states = [m["state"] for m in client.get("/admin/queues/default/messages", params={"count": 2}).json()]
    assert states == ["pending", "waiting"]
    assert client.get("/admin/queues/default/malformed").json() == []
    assert client.get("/admin/queues/nope").status_code == 404
    assert client.get("/admin/queues/default/messages", params={"count": 0}).status_code == 422
