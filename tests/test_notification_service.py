from uuid import UUID, uuid4

import pytest
from fastapi.testclient import TestClient

EMAIL = {"recipient": "alice@example.com", "channel": "email", "subject": "Hi", "message": "Welcome!"}


def test_create_returns_202_accepted(notification_client: TestClient) -> None:
    response = notification_client.post("/notifications", json=EMAIL)

    assert response.status_code == 202
    body = response.json()
    UUID(body["id"])
    assert body["status"] == "accepted"
    assert notification_client.get(f"/notifications/{body['id']}").json() == body


def test_ids_are_unique(notification_client: TestClient) -> None:
    ids = {notification_client.post("/notifications", json=EMAIL).json()["id"] for _ in range(20)}
    assert len(ids) == 20


def test_channel_filter(notification_client: TestClient) -> None:
    notification_client.post("/notifications", json=EMAIL)
    notification_client.post("/notifications", json={"recipient": "+15550100", "channel": "sms", "message": "Code 1"})

    sms = notification_client.get("/notifications", params={"channel": "sms"}).json()

    assert [n["channel"] for n in sms] == ["sms"]
    assert notification_client.get("/notifications", params={"channel": "fax"}).status_code == 422


def test_unknown_notification_returns_404(notification_client: TestClient) -> None:
    assert notification_client.get(f"/notifications/{uuid4()}").status_code == 404


def test_malformed_id_is_a_validation_error(notification_client: TestClient) -> None:
    assert notification_client.get("/notifications/not-a-uuid").status_code == 422


@pytest.mark.parametrize(
    "payload",
    [
        {**EMAIL, "channel": "pigeon"},
        {**EMAIL, "message": ""},
        {**EMAIL, "message": "x" * 5001},
        {"channel": "email", "message": "no recipient"},
    ],
)
def test_invalid_notifications_are_rejected(notification_client: TestClient, payload: dict) -> None:
    assert notification_client.post("/notifications", json=payload).status_code == 422
