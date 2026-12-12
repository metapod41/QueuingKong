from fastapi import APIRouter
from fastapi.testclient import TestClient

from core.app_factory import create_app
from gateway.config import GatewaySettings


def _assert_error_envelope(body: dict, status_code: int, headers=None) -> None:
    assert set(body) == {"error"}
    assert set(body["error"]) == {"status_code", "message", "details", "request_id"}
    assert body["error"]["status_code"] == status_code
    if headers is not None:  # the ID a client quotes is the one in the header and the logs
        assert body["error"]["request_id"] == headers["x-request-id"]


def test_unknown_route_returns_json_404(gateway_client: TestClient) -> None:
    response = gateway_client.get("/does-not-exist")

    assert response.status_code == 404
    _assert_error_envelope(response.json(), 404, response.headers)
    assert response.json()["error"]["message"] == "Not Found"


def test_wrong_method_returns_json_405(gateway_client: TestClient) -> None:
    response = gateway_client.delete("/health")

    assert response.status_code == 405
    _assert_error_envelope(response.json(), 405)
    assert "allow" in response.headers  # headers from the exception are preserved


def test_validation_error_lists_fields_without_echoing_input(user_client: TestClient) -> None:
    response = user_client.post("/users", json={"username": "x", "email": "secret-not-an-email"})

    assert response.status_code == 422
    body = response.json()
    _assert_error_envelope(body, 422)
    failed_fields = {tuple(item["location"]) for item in body["error"]["details"]}
    assert failed_fields == {("body", "username"), ("body", "email")}
    assert "secret-not-an-email" not in response.text


def test_unhandled_exception_returns_generic_500() -> None:
    router = APIRouter()

    @router.get("/boom")
    async def boom() -> None:
        raise RuntimeError("password=hunter2 leaked in an exception message")

    app = create_app(GatewaySettings(_env_file=None), title="test", routers=[router])
    # raise_server_exceptions=False makes the client return the 500 response
    # the real server would send, instead of re-raising in the test.
    with TestClient(app, raise_server_exceptions=False) as client:
        response = client.get("/boom")

    assert response.status_code == 500
    _assert_error_envelope(response.json(), 500, response.headers)
    assert response.headers["x-correlation-id"] == response.headers["x-request-id"]
    assert response.json()["error"]["message"] == "Internal server error"
    assert "hunter2" not in response.text
    assert "RuntimeError" not in response.text


def test_docs_are_disabled_in_production() -> None:
    app = create_app(
        GatewaySettings(_env_file=None, environment="production", jwt_secret_key="s" * 32, database_url="postgresql+asyncpg://u:p@db/qk"), title="test"
    )
    with TestClient(app) as client:
        assert client.get("/docs").status_code == 404
        assert client.get("/openapi.json").status_code == 404
        assert client.get("/health").status_code == 200


def test_docs_are_enabled_outside_production(gateway_client: TestClient) -> None:
    assert gateway_client.get("/docs").status_code == 200
    assert gateway_client.get("/openapi.json").status_code == 200
