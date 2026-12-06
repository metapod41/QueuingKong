from fastapi.testclient import TestClient

from core import __version__


def test_root_identifies_the_gateway(gateway_client: TestClient) -> None:
    response = gateway_client.get("/")

    assert response.status_code == 200
    assert response.json() == {
        "name": "QueuingKong API Gateway",
        "version": __version__,
        "environment": "testing",
    }


def test_unrouted_paths_are_not_forwarded(gateway_client: TestClient) -> None:
    """Only registered prefixes are proxied; services' own paths are not exposed."""
    assert gateway_client.get("/users").status_code == 404
