"""The /auth and /admin/users APIs, end to end through the gateway app."""

from datetime import timedelta

import pytest
from fastapi.testclient import TestClient

from conftest import ADMIN_PASSWORD, ADMIN_USERNAME, TEST_JWT_SECRET, login
from gateway.auth.models import utc_now
from gateway.auth.tokens import TokenService

ALICE = {"username": "alice", "password": "wonderland-key-01"}


@pytest.fixture
def gw(make_gateway) -> TestClient:
    """Gateway client with no default credentials."""
    return make_gateway(as_admin=False)


def register_and_login(client: TestClient, username: str = "alice", password: str = "wonderland-key-01") -> dict:
    assert client.post("/auth/register", json={"username": username, "password": password}).status_code == 201
    return login(client, username, password)


# --- Registration -------------------------------------------------------------------


def test_register_creates_a_user_role_account(gw: TestClient) -> None:
    response = gw.post("/auth/register", json=ALICE)

    assert response.status_code == 201
    body = response.json()
    assert body["username"] == "alice"
    assert body["roles"] == ["user"]
    assert body["disabled"] is False
    assert "password" not in response.text and "argon2" not in response.text


def test_usernames_are_unique_case_insensitively(gw: TestClient) -> None:
    gw.post("/auth/register", json=ALICE)
    response = gw.post("/auth/register", json={"username": "ALICE", "password": "second-secret-01"})
    assert response.status_code == 409


@pytest.mark.parametrize(
    "payload",
    [
        {"username": "alice", "password": "short"},
        {"username": "alice", "password": "x" * 129},
        {"username": "alice", "password": "my-alice-password"},  # contains the username
        {"username": "a", "password": "long-enough-password"},
        {"username": "bad name", "password": "long-enough-password"},
        {"username": "alice"},
    ],
)
def test_invalid_registrations_are_rejected(gw: TestClient, payload: dict) -> None:
    response = gw.post("/auth/register", json=payload)
    assert response.status_code == 422
    assert "my-alice-password" not in response.text  # passwords are never echoed


def test_self_registration_can_be_disabled(make_gateway) -> None:
    client = make_gateway(as_admin=False, allow_self_registration=False)
    assert client.post("/auth/register", json=ALICE).status_code == 403


# --- Login and tokens -------------------------------------------------------------------


def test_login_returns_a_bearer_token_that_is_not_cacheable(gw: TestClient) -> None:
    gw.post("/auth/register", json=ALICE)
    response = gw.post("/auth/token", json=ALICE)

    assert response.status_code == 200
    assert response.json()["token_type"] == "bearer"
    assert response.json()["expires_in"] == 900
    assert response.headers["cache-control"] == "no-store"


def test_wrong_password_and_unknown_user_look_identical(gw: TestClient) -> None:
    gw.post("/auth/register", json=ALICE)
    wrong_password = gw.post("/auth/token", json={"username": "alice", "password": "incorrect-pass-1"})
    unknown_user = gw.post("/auth/token", json={"username": "mallory", "password": "incorrect-pass-1"})

    assert wrong_password.status_code == unknown_user.status_code == 401
    without_ids = [{**r.json()["error"], "request_id": None} for r in (wrong_password, unknown_user)]
    assert without_ids[0] == without_ids[1]  # only the per-request ID differs
    assert wrong_password.json()["error"]["message"] == "Incorrect username or password"


def test_login_is_case_insensitive_on_username(gw: TestClient) -> None:
    gw.post("/auth/register", json=ALICE)
    assert gw.post("/auth/token", json={"username": "Alice", "password": ALICE["password"]}).status_code == 200


def test_me_with_token(gw: TestClient) -> None:
    headers = register_and_login(gw)
    me = gw.get("/auth/me", headers=headers).json()

    assert me["username"] == "alice"
    assert me["auth_method"] == "jwt"
    assert me["effective_roles"] == ["user"]


def test_missing_credentials_give_401_with_challenge(gw: TestClient) -> None:
    response = gw.get("/auth/me")
    assert response.status_code == 401
    assert response.headers["www-authenticate"] == 'Bearer realm="queuingkong"'


@pytest.mark.parametrize(
    "authorization",
    ["Bearer not-a-jwt", "Basic YWxpY2U6cGFzcw==", "Bearer", "Token abc", "bearer "],
)
def test_bad_authorization_headers_give_401_invalid_token(gw: TestClient, authorization: str) -> None:
    response = gw.get("/auth/me", headers={"Authorization": authorization})
    assert response.status_code == 401
    assert 'error="invalid_token"' in response.headers["www-authenticate"]


def test_expired_token_is_rejected(gw: TestClient) -> None:
    register_and_login(gw)
    user = gw.portal.call(gw.app.state.auth.users.get_by_username, "alice")
    expired = TokenService(
        TEST_JWT_SECRET, algorithm="HS256", issuer="queuingkong-gateway", audience="queuingkong",
        ttl=timedelta(seconds=-60),
    ).issue(user)

    response = gw.get("/auth/me", headers={"Authorization": f"Bearer {expired.access_token}"})
    assert response.status_code == 401
    assert response.json()["error"]["message"] == "Invalid or expired credentials"


def test_token_from_another_gateway_secret_is_rejected(make_gateway, gw: TestClient) -> None:
    other = make_gateway(as_admin=False, jwt_secret_key="another-secret-" + "y" * 32)
    foreign = login(other, ADMIN_USERNAME, ADMIN_PASSWORD)
    assert gw.get("/auth/me", headers=foreign).status_code == 401


def test_both_credentials_at_once_are_rejected(gw: TestClient) -> None:
    headers = register_and_login(gw)
    response = gw.get("/auth/me", headers=headers | {"X-API-Key": "qk_0123456789ab_x"})
    assert response.status_code == 401
    assert "exactly one credential" in response.json()["error"]["message"]


def test_disabling_a_user_revokes_their_existing_token_immediately(gw: TestClient) -> None:
    user_headers = register_and_login(gw)
    admin = login(gw, ADMIN_USERNAME, ADMIN_PASSWORD)

    gw.patch("/admin/users/alice", json={"disabled": True}, headers=admin)

    assert gw.get("/auth/me", headers=user_headers).status_code == 401
    assert gw.post("/auth/token", json=ALICE).status_code == 401


def test_role_changes_apply_to_existing_tokens(gw: TestClient) -> None:
    user_headers = register_and_login(gw)
    admin = login(gw, ADMIN_USERNAME, ADMIN_PASSWORD)
    assert gw.get("/admin/users", headers=user_headers).status_code == 403

    gw.patch("/admin/users/alice", json={"roles": ["admin"]}, headers=admin)

    assert gw.get("/admin/users", headers=user_headers).status_code == 200


# --- API keys -------------------------------------------------------------------------


def create_key(client: TestClient, headers: dict, **body) -> dict:
    response = client.post("/auth/api-keys", json={"name": "ci"} | body, headers=headers)
    assert response.status_code == 201, response.text
    return response.json()


def test_api_key_is_shown_once_and_authenticates(gw: TestClient) -> None:
    headers = register_and_login(gw)
    created = create_key(gw, headers)

    assert created["api_key"].startswith(f"qk_{created['key_id']}_")
    listed = gw.get("/auth/api-keys", headers=headers).json()
    assert [k["key_id"] for k in listed] == [created["key_id"]]
    assert "api_key" not in listed[0] and created["api_key"] not in str(listed)

    me = gw.get("/auth/me", headers={"X-API-Key": created["api_key"]}).json()
    assert me["auth_method"] == "api_key"
    assert me["api_key_id"] == created["key_id"]


def test_api_key_records_last_use(gw: TestClient) -> None:
    headers = register_and_login(gw)
    created = create_key(gw, headers)
    assert gw.get("/auth/api-keys", headers=headers).json()[0]["last_used_at"] is None

    gw.get("/auth/me", headers={"X-API-Key": created["api_key"]})

    assert gw.get("/auth/api-keys", headers=headers).json()[0]["last_used_at"] is not None


def test_api_key_cannot_create_more_keys(gw: TestClient) -> None:
    created = create_key(gw, register_and_login(gw))
    response = gw.post("/auth/api-keys", json={"name": "x"}, headers={"X-API-Key": created["api_key"]})
    assert response.status_code == 403


def test_key_cannot_exceed_owner_roles(gw: TestClient) -> None:
    headers = register_and_login(gw)
    response = gw.post("/auth/api-keys", json={"name": "x", "roles": ["admin"]}, headers=headers)
    assert response.status_code == 403


def test_admin_can_create_a_narrower_user_only_key(gw: TestClient) -> None:
    admin = login(gw, ADMIN_USERNAME, ADMIN_PASSWORD)
    key = create_key(gw, admin, roles=["user"])["api_key"]

    assert gw.get("/auth/me", headers={"X-API-Key": key}).json()["effective_roles"] == ["user"]
    assert gw.get("/admin/users", headers={"X-API-Key": key}).status_code == 403


def test_revoked_key_stops_working(gw: TestClient) -> None:
    headers = register_and_login(gw)
    created = create_key(gw, headers)

    assert gw.delete(f"/auth/api-keys/{created['key_id']}", headers=headers).status_code == 204
    assert gw.delete(f"/auth/api-keys/{created['key_id']}", headers=headers).status_code == 204  # idempotent
    assert gw.get("/auth/me", headers={"X-API-Key": created["api_key"]}).status_code == 401
    assert gw.get("/auth/api-keys", headers=headers).json()[0]["revoked_at"] is not None


def test_users_cannot_see_or_revoke_each_others_keys(gw: TestClient) -> None:
    alice = register_and_login(gw)
    bob = register_and_login(gw, "bob", "builder-key-0123")
    key = create_key(gw, alice)

    assert gw.get("/auth/api-keys", headers=bob).json() == []
    assert gw.delete(f"/auth/api-keys/{key['key_id']}", headers=bob).status_code == 404  # not 403
    assert gw.get("/auth/me", headers={"X-API-Key": key["api_key"]}).status_code == 200


def test_admin_can_revoke_any_key(gw: TestClient) -> None:
    key = create_key(gw, register_and_login(gw))
    admin = login(gw, ADMIN_USERNAME, ADMIN_PASSWORD)

    assert gw.delete(f"/auth/api-keys/{key['key_id']}", headers=admin).status_code == 204
    assert gw.get("/auth/me", headers={"X-API-Key": key["api_key"]}).status_code == 401


def test_expired_key_stops_working(gw: TestClient) -> None:
    created = create_key(gw, register_and_login(gw), expires_in_days=1)
    # Jump the service's clock two days ahead instead of editing stored data.
    gw.app.state.auth.now = lambda: utc_now() + timedelta(days=2)

    assert gw.get("/auth/me", headers={"X-API-Key": created["api_key"]}).status_code == 401


def test_disabled_owner_disables_their_keys(gw: TestClient) -> None:
    key = create_key(gw, register_and_login(gw))["api_key"]
    gw.patch("/admin/users/alice", json={"disabled": True}, headers=login(gw, ADMIN_USERNAME, ADMIN_PASSWORD))
    assert gw.get("/auth/me", headers={"X-API-Key": key}).status_code == 401


def test_demoting_owner_narrows_their_keys(gw: TestClient) -> None:
    admin = login(gw, ADMIN_USERNAME, ADMIN_PASSWORD)
    gw.post("/admin/users", json={"username": "ops", "password": "operations-key-1", "roles": ["admin"]}, headers=admin)
    key = create_key(gw, login(gw, "ops", "operations-key-1"))["api_key"]
    assert gw.get("/admin/users", headers={"X-API-Key": key}).status_code == 200

    gw.patch("/admin/users/ops", json={"roles": ["user"]}, headers=admin)

    assert gw.get("/admin/users", headers={"X-API-Key": key}).status_code == 403
    assert gw.get("/auth/me", headers={"X-API-Key": key}).json()["effective_roles"] == ["user"]


@pytest.mark.parametrize("bad_key", ["qk_0123456789ab_wrongsecret", "garbage", "qk_", ""])
def test_unknown_or_malformed_keys_are_rejected(gw: TestClient, bad_key: str) -> None:
    response = gw.get("/auth/me", headers={"X-API-Key": bad_key})
    assert response.status_code == 401
    assert response.json()["error"]["message"] == "Invalid or expired credentials"


def test_tampered_secret_is_rejected(gw: TestClient) -> None:
    key = create_key(gw, register_and_login(gw))["api_key"]
    tampered = key[:-1] + ("A" if key[-1] != "A" else "B")
    assert gw.get("/auth/me", headers={"X-API-Key": tampered}).status_code == 401


# --- Admin: users ---------------------------------------------------------------------------


def test_admin_user_endpoints_require_admin(gw: TestClient) -> None:
    assert gw.get("/admin/users").status_code == 401
    assert gw.get("/admin/users", headers=register_and_login(gw)).status_code == 403


def test_admin_creates_and_lists_users(gw: TestClient) -> None:
    admin = login(gw, ADMIN_USERNAME, ADMIN_PASSWORD)
    created = gw.post(
        "/admin/users", json={"username": "ops", "password": "operations-key-1", "roles": ["admin"]}, headers=admin
    )

    assert created.status_code == 201
    assert created.json()["roles"] == ["admin"]
    assert {u["username"] for u in gw.get("/admin/users", headers=admin).json()} == {"admin", "ops"}


def test_unknown_user_update_is_404(gw: TestClient) -> None:
    admin = login(gw, ADMIN_USERNAME, ADMIN_PASSWORD)
    assert gw.patch("/admin/users/nobody", json={"disabled": True}, headers=admin).status_code == 404


@pytest.mark.parametrize("change", [{"disabled": True}, {"roles": ["user"]}])
def test_last_admin_cannot_be_removed(gw: TestClient, change: dict) -> None:
    admin = login(gw, ADMIN_USERNAME, ADMIN_PASSWORD)
    response = gw.patch(f"/admin/users/{ADMIN_USERNAME}", json=change, headers=admin)
    assert response.status_code == 409


def test_an_admin_can_be_removed_while_another_remains(gw: TestClient) -> None:
    admin = login(gw, ADMIN_USERNAME, ADMIN_PASSWORD)
    gw.post("/admin/users", json={"username": "ops", "password": "operations-key-1", "roles": ["admin"]}, headers=admin)
    assert gw.patch(f"/admin/users/{ADMIN_USERNAME}", json={"roles": ["user"]}, headers=admin).status_code == 200


def test_admin_services_require_admin(gw: TestClient) -> None:
    assert gw.get("/admin/services").status_code == 401
    assert gw.get("/admin/services", headers=register_and_login(gw)).status_code == 403
    assert gw.get("/admin/services", headers=login(gw, ADMIN_USERNAME, ADMIN_PASSWORD)).status_code == 200


def test_health_and_docs_stay_public(gw: TestClient) -> None:
    assert gw.get("/health").status_code == 200
    assert gw.get("/").status_code == 200
    assert gw.get("/openapi.json").status_code == 200
