"""Authentication and authorization enforced on proxied routes, plus startup config."""

import asyncio

import httpx
import pytest
from fastapi.testclient import TestClient
from pydantic import ValidationError

from conftest import ADMIN_PASSWORD, ADMIN_USERNAME, build_test_gateway, gateway_settings, login
from gateway.config import GatewaySettings
from gateway.routing.models import ServiceRoute


@pytest.fixture
def anon(make_gateway, recorder) -> TestClient:
    return make_gateway(recorder, as_admin=False)


def user_headers(client: TestClient) -> dict[str, str]:
    client.post("/auth/register", json={"username": "alice", "password": "wonderland-key-01"})
    return login(client, "alice", "wonderland-key-01")


# --- Enforcement ------------------------------------------------------------------------


def test_anonymous_requests_never_reach_the_upstream(anon: TestClient, recorder) -> None:
    response = anon.get("/api/users")

    assert response.status_code == 401
    assert response.headers["www-authenticate"] == 'Bearer realm="queuingkong"'
    assert recorder.requests == []


def test_invalid_token_on_proxied_route_is_401(anon: TestClient, recorder) -> None:
    assert anon.get("/api/users", headers={"Authorization": "Bearer forged"}).status_code == 401
    assert recorder.requests == []


def test_user_can_read_products_but_not_write(anon: TestClient, recorder) -> None:
    headers = user_headers(anon)

    assert anon.get("/api/products", headers=headers).status_code == 200
    denied = anon.post("/api/products", json={}, headers=headers)
    assert denied.status_code == 403
    assert denied.json()["error"]["message"] == "Requires role for POST: admin"
    assert [r.method for r in recorder.requests] == ["GET"]


def test_admin_can_write_products(anon: TestClient, recorder) -> None:
    admin = login(anon, ADMIN_USERNAME, ADMIN_PASSWORD)
    assert anon.post("/api/products", json={}, headers=admin).status_code == 200
    assert recorder.last.method == "POST"


def test_route_level_roles(make_gateway, make_recorder) -> None:
    recorder = make_recorder()
    admin_only = ServiceRoute(name="ops", prefix="/api/ops", upstream_url="http://ops:9000", roles=("admin",))
    client = make_gateway(recorder, as_admin=False, services=[admin_only])

    assert client.get("/api/ops", headers=user_headers(client)).status_code == 403
    assert client.get("/api/ops", headers=login(client, ADMIN_USERNAME, ADMIN_PASSWORD)).status_code == 200


def test_public_route_allows_anonymous_but_rejects_bad_credentials(make_gateway, make_recorder) -> None:
    recorder = make_recorder()
    status = ServiceRoute(name="status", prefix="/api/status", upstream_url="http://status:9000", public=True)
    client = make_gateway(recorder, as_admin=False, services=[status])

    assert client.get("/api/status").status_code == 200
    assert "x-user-id" not in recorder.last.headers
    assert client.get("/api/status", headers={"Authorization": "Bearer nope"}).status_code == 401


def test_api_key_works_through_the_proxy(anon: TestClient, recorder) -> None:
    token = user_headers(anon)
    key = anon.post("/auth/api-keys", json={"name": "ci"}, headers=token).json()["api_key"]

    assert anon.get("/api/users", headers={"X-API-Key": key}).status_code == 200
    assert recorder.last.headers["x-auth-method"] == "api_key"


# --- What the upstream sees ---------------------------------------------------------------


def test_verified_identity_is_forwarded(anon: TestClient, recorder) -> None:
    anon.get("/api/users", headers=user_headers(anon))
    alice = anon.portal.call(anon.app.state.auth.users.get_by_username, "alice")

    headers = recorder.last.headers
    assert headers["x-user-id"] == str(alice.id)
    assert headers["x-user-name"] == "alice"
    assert headers["x-user-roles"] == "user"
    assert headers["x-auth-method"] == "jwt"


def test_admin_identity_lists_implied_roles(mocked_gateway: TestClient, recorder) -> None:
    mocked_gateway.get("/api/users")
    assert recorder.last.headers["x-user-roles"] == "admin,user"


def test_credentials_are_not_forwarded_upstream(anon: TestClient, recorder) -> None:
    token = user_headers(anon)
    key = anon.post("/auth/api-keys", json={"name": "ci"}, headers=token).json()["api_key"]

    anon.get("/api/users", headers=token)
    assert "authorization" not in recorder.last.headers
    anon.get("/api/users", headers={"X-API-Key": key})
    assert "x-api-key" not in recorder.last.headers


def test_client_cannot_spoof_identity_headers(anon: TestClient, recorder) -> None:
    spoofed = {"X-User-Id": "00000000-0000-0000-0000-000000000000", "X-User-Roles": "admin", "X-Auth-Method": "jwt"}
    anon.get("/api/users", headers=user_headers(anon) | spoofed)

    headers = recorder.last.headers
    assert headers.get_list("x-user-roles") == ["user"]
    assert headers["x-user-id"] != spoofed["X-User-Id"]


def test_spoofed_identity_headers_are_dropped_on_public_routes(make_gateway, make_recorder) -> None:
    recorder = make_recorder()
    status = ServiceRoute(name="status", prefix="/api/status", upstream_url="http://status:9000", public=True)
    client = make_gateway(recorder, as_admin=False, services=[status])

    client.get("/api/status", headers={"X-User-Id": "x", "X-User-Roles": "admin"})

    assert "x-user-id" not in recorder.last.headers
    assert "x-user-roles" not in recorder.last.headers


def test_end_to_end_with_real_services(proxied_gateway: TestClient) -> None:
    created = proxied_gateway.post("/api/products", json={"name": "Desk", "price": "10.00", "stock": 1})
    assert created.status_code == 201


# --- Startup configuration -------------------------------------------------------------------


@pytest.mark.parametrize("environment", ["staging", "production"])
def test_jwt_secret_is_required_outside_development(environment: str) -> None:
    with pytest.raises(ValidationError, match="jwt_secret_key is required"):
        GatewaySettings(_env_file=None, environment=environment, database_url="postgresql+asyncpg://u:p@db/qk")


@pytest.mark.parametrize(("algorithm", "minimum"), [("HS256", 32), ("HS384", 48), ("HS512", 64)])
def test_jwt_secret_must_match_algorithm_strength(algorithm: str, minimum: int) -> None:
    with pytest.raises(ValidationError, match=f"at least {minimum}"):
        GatewaySettings(_env_file=None, jwt_algorithm=algorithm, jwt_secret_key="s" * (minimum - 1))
    GatewaySettings(_env_file=None, jwt_algorithm=algorithm, jwt_secret_key="s" * minimum)


def test_bootstrap_admin_needs_both_fields() -> None:
    with pytest.raises(ValidationError, match="both"):
        GatewaySettings(_env_file=None, bootstrap_admin_username="admin")


def test_bootstrap_admin_password_must_be_strong() -> None:
    with pytest.raises(ValidationError, match="at least 12"):
        GatewaySettings(_env_file=None, bootstrap_admin_username="admin", bootstrap_admin_password="short")


def test_development_without_secret_uses_ephemeral_key(make_gateway) -> None:
    client = make_gateway(as_admin=False, environment="development", jwt_secret_key=None)
    assert client.get("/auth/me", headers=login(client, ADMIN_USERNAME, ADMIN_PASSWORD)).status_code == 200


def test_bootstrap_admin_is_created_once_and_never_overwritten() -> None:
    app = build_test_gateway()
    with TestClient(app) as client:
        admin = client.portal.call(app.state.auth.users.get_by_username, ADMIN_USERNAME)
        original_hash = admin.password_hash
        assert login(client, ADMIN_USERNAME, ADMIN_PASSWORD)

    # Second startup of the same app (same store): the account is left alone.
    with TestClient(app) as client:
        assert client.portal.call(app.state.auth.users.get_by_username, ADMIN_USERNAME).password_hash == original_hash
        assert len(client.portal.call(app.state.auth.users.list)) == 1


def test_no_bootstrap_means_no_accounts() -> None:
    app = build_test_gateway(bootstrap_admin_username=None, bootstrap_admin_password=None)
    with TestClient(app) as client:
        assert client.portal.call(app.state.auth.users.list) == []


# --- Concurrency --------------------------------------------------------------------------------


async def test_concurrent_registrations_of_one_username_create_exactly_one_account() -> None:
    """Hashing happens before the check-and-insert, so there is no await between them."""
    app = build_test_gateway()
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://gw") as client:
        responses = await asyncio.gather(
            *(
                client.post("/auth/register", json={"username": "racer", "password": f"finish-line-{i:02d}"})
                for i in range(10)
            )
        )

    assert sorted(r.status_code for r in responses) == [201] + [409] * 9
    assert [u.username for u in await app.state.auth.users.list()] == ["racer"]


def test_settings_helper_is_valid() -> None:
    assert gateway_settings().jwt_secret_key is not None


def test_bootstrap_admin_password_must_not_contain_username() -> None:
    with pytest.raises(ValidationError, match="must not contain the username"):
        GatewaySettings(_env_file=None, bootstrap_admin_username="admin", bootstrap_admin_password="admin-password-123")
