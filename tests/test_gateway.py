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


def test_gateway_does_not_forward_yet(gateway_client: TestClient) -> None:
    """Routing arrives in Brick 2; until then service paths are unknown."""
    assert gateway_client.get("/users").status_code == 404
