import pytest
from fastapi.testclient import TestClient

from services.user_service.config import UserServiceSettings
from services.user_service.main import build_app

ALICE = {"username": "alice", "email": "alice@example.com", "full_name": "Alice Johnson"}


def test_create_then_fetch_user(user_client: TestClient) -> None:
    created = user_client.post("/users", json=ALICE)

    assert created.status_code == 201
    user = created.json()
    assert user["id"] == 1
    assert user["username"] == "alice"
    assert "created_at" in user

    fetched = user_client.get(f"/users/{user['id']}")
    assert fetched.status_code == 200
    assert fetched.json() == user


def test_ids_are_sequential(user_client: TestClient) -> None:
    first = user_client.post("/users", json=ALICE).json()
    second = user_client.post("/users", json={"username": "bob", "email": "bob@example.com"}).json()

    assert (first["id"], second["id"]) == (1, 2)
    assert second["full_name"] is None


@pytest.mark.parametrize(
    "duplicate",
    [
        {"username": "ALICE", "email": "other@example.com"},
        {"username": "someone", "email": "Alice@Example.com"},
    ],
)
def test_duplicates_are_rejected_case_insensitively(user_client: TestClient, duplicate: dict) -> None:
    user_client.post("/users", json=ALICE)

    response = user_client.post("/users", json=duplicate)

    assert response.status_code == 409
    assert response.json()["error"]["status_code"] == 409


def test_missing_user_returns_404(user_client: TestClient) -> None:
    response = user_client.get("/users/999")

    assert response.status_code == 404
    assert response.json()["error"]["message"] == "User 999 not found"


def test_non_integer_id_is_a_validation_error(user_client: TestClient) -> None:
    assert user_client.get("/users/abc").status_code == 422


@pytest.mark.parametrize(
    "payload",
    [
        {"username": "ab", "email": "a@b.co"},  # too short
        {"username": "has space", "email": "a@b.co"},  # bad characters
        {"username": "valid_name", "email": "no-at-sign"},
        {"username": "valid_name"},  # missing email
        {},
    ],
)
def test_invalid_payloads_are_rejected(user_client: TestClient, payload: dict) -> None:
    assert user_client.post("/users", json=payload).status_code == 422


def test_pagination(user_client: TestClient) -> None:
    for i in range(5):
        user_client.post("/users", json={"username": f"user{i}", "email": f"user{i}@example.com"})

    page = user_client.get("/users", params={"limit": 2, "offset": 1}).json()

    assert [u["username"] for u in page] == ["user1", "user2"]
    assert user_client.get("/users", params={"offset": 10}).json() == []


@pytest.mark.parametrize("params", [{"limit": 0}, {"limit": 101}, {"offset": -1}])
def test_pagination_bounds(user_client: TestClient, params: dict) -> None:
    assert user_client.get("/users", params=params).status_code == 422


def test_seed_data_is_loaded_when_enabled() -> None:
    app = build_app(UserServiceSettings(_env_file=None, seed_demo_data=True))
    with TestClient(app) as client:
        usernames = [u["username"] for u in client.get("/users").json()]

    assert usernames == ["alice", "bob"]


def test_each_app_instance_has_its_own_storage() -> None:
    settings = UserServiceSettings(_env_file=None, seed_demo_data=False)
    with TestClient(build_app(settings)) as first, TestClient(build_app(settings)) as second:
        first.post("/users", json=ALICE)
        assert second.get("/users").json() == []
