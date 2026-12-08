from fastapi.testclient import TestClient

REPORTS = {"name": "reports", "prefix": "/api/reports", "upstream_url": "http://127.0.0.1:9100/v1"}


def test_lists_default_routes(mocked_gateway: TestClient) -> None:
    services = mocked_gateway.get("/admin/services").json()
    assert [s["prefix"] for s in services] == ["/api/notifications", "/api/products", "/api/users"]


def test_get_one_and_missing(mocked_gateway: TestClient) -> None:
    assert mocked_gateway.get("/admin/services/user-service").json()["prefix"] == "/api/users"
    assert mocked_gateway.get("/admin/services/nope").status_code == 404


def test_registered_service_is_routable_immediately(mocked_gateway: TestClient, recorder) -> None:
    assert mocked_gateway.get("/api/reports/2026").status_code == 404

    created = mocked_gateway.post("/admin/services", json=REPORTS)
    assert created.status_code == 201
    body = created.json()
    assert body.items() >= (REPORTS | {"timeout_seconds": None, "public": False, "roles": [], "write_roles": []}).items()
    assert body["instances"] == [{"url": REPORTS["upstream_url"], "weight": 1}]
    assert body["load_balancing"] == "round_robin"

    assert mocked_gateway.get("/api/reports/2026").status_code == 200
    assert str(recorder.last.url) == "http://127.0.0.1:9100/v1/2026"


def test_duplicate_name_or_prefix_conflicts(mocked_gateway: TestClient) -> None:
    mocked_gateway.post("/admin/services", json=REPORTS)

    assert mocked_gateway.post("/admin/services", json=REPORTS).status_code == 409
    same_prefix = REPORTS | {"name": "other"}
    response = mocked_gateway.post("/admin/services", json=same_prefix)
    assert response.status_code == 409
    assert "already used" in response.json()["error"]["message"]


def test_put_replaces_a_route(mocked_gateway: TestClient, recorder) -> None:
    moved = {"name": "user-service", "prefix": "/api/users", "upstream_url": "http://10.0.0.5:8001/users"}

    assert mocked_gateway.put("/admin/services/user-service", json=moved).status_code == 200
    mocked_gateway.get("/api/users/1")

    assert str(recorder.last.url) == "http://10.0.0.5:8001/users/1"


def test_put_creates_when_missing(mocked_gateway: TestClient) -> None:
    assert mocked_gateway.put("/admin/services/reports", json=REPORTS).status_code == 200
    assert mocked_gateway.get("/admin/services/reports").status_code == 200


def test_put_name_must_match_url(mocked_gateway: TestClient) -> None:
    assert mocked_gateway.put("/admin/services/other", json=REPORTS).status_code == 422


def test_delete_stops_routing(mocked_gateway: TestClient) -> None:
    assert mocked_gateway.delete("/admin/services/product-service").status_code == 204
    assert mocked_gateway.get("/api/products").status_code == 404
    assert mocked_gateway.delete("/admin/services/product-service").status_code == 404


def test_invalid_registrations_are_rejected(mocked_gateway: TestClient) -> None:
    bad = [
        REPORTS | {"prefix": "/admin/hijack"},
        REPORTS | {"prefix": "/health"},
        REPORTS | {"prefix": "/api/../admin"},
        REPORTS | {"upstream_url": "file:///etc/passwd"},
        REPORTS | {"upstream_url": "http://user:pw@host/x"},
        {"name": "x"},
    ]
    for payload in bad:
        assert mocked_gateway.post("/admin/services", json=payload).status_code == 422, payload


def test_admin_endpoints_are_never_proxied(mocked_gateway: TestClient, recorder) -> None:
    mocked_gateway.get("/admin/services")
    assert recorder.requests == []
