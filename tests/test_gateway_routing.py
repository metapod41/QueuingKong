"""End-to-end routing: client -> gateway -> real service apps (in-process)."""

from fastapi.testclient import TestClient


def test_all_three_services_are_reachable_through_the_gateway(proxied_gateway: TestClient) -> None:
    for path in ["/api/users", "/api/products", "/api/notifications"]:
        response = proxied_gateway.get(path)
        assert response.status_code == 200, path
        assert response.json() == []


def test_create_and_fetch_user_through_the_gateway(proxied_gateway: TestClient) -> None:
    created = proxied_gateway.post("/api/users", json={"username": "alice", "email": "alice@example.com"})

    assert created.status_code == 201
    user_id = created.json()["id"]
    assert proxied_gateway.get(f"/api/users/{user_id}").json()["username"] == "alice"


def test_query_parameters_reach_the_service(proxied_gateway: TestClient) -> None:
    for name, stock in [("A", 1), ("B", 0)]:
        proxied_gateway.post("/api/products", json={"name": name, "price": "1.00", "stock": stock})

    in_stock = proxied_gateway.get("/api/products", params={"in_stock": "true"}).json()
    assert [p["name"] for p in in_stock] == ["A"]


def test_notifications_round_trip(proxied_gateway: TestClient) -> None:
    created = proxied_gateway.post(
        "/api/notifications", json={"recipient": "a@b.co", "channel": "sms", "message": "hi"}
    )
    assert created.status_code == 202
    assert proxied_gateway.get(f"/api/notifications/{created.json()['id']}").status_code == 200


def test_service_errors_pass_through_in_the_shared_envelope(proxied_gateway: TestClient) -> None:
    not_found = proxied_gateway.get("/api/users/999")
    invalid = proxied_gateway.post("/api/users", json={"username": "x"})

    assert not_found.status_code == 404
    assert not_found.json()["error"]["message"] == "User 999 not found"
    assert invalid.status_code == 422
    assert invalid.json()["error"]["message"] == "Request validation failed"


def test_conflict_from_service_is_relayed(proxied_gateway: TestClient) -> None:
    payload = {"username": "bob", "email": "bob@example.com"}
    proxied_gateway.post("/api/users", json=payload)
    assert proxied_gateway.post("/api/users", json=payload).status_code == 409


def test_service_redirect_does_not_leak_internal_address(proxied_gateway: TestClient) -> None:
    # FastAPI redirects /users/ to /users; the Location must point at the gateway.
    response = proxied_gateway.get("/api/users/", follow_redirects=False)

    assert response.status_code == 307
    assert response.headers["location"] == "http://testserver/api/users"
    assert proxied_gateway.get("/api/users/").status_code == 200  # following it works


def test_unknown_path_is_a_gateway_404(proxied_gateway: TestClient) -> None:
    response = proxied_gateway.get("/api/unknown")
    assert response.status_code == 404
    assert response.json()["error"]["message"] == "Not Found"


def test_service_paths_are_only_reachable_under_their_prefix(proxied_gateway: TestClient) -> None:
    assert proxied_gateway.get("/users").status_code == 404
    assert proxied_gateway.get("/api/usersx").status_code == 404


def test_gateway_endpoints_keep_working(proxied_gateway: TestClient) -> None:
    assert proxied_gateway.get("/health").json()["service"] == "gateway"
    assert proxied_gateway.get("/").status_code == 200
    assert proxied_gateway.delete("/health").status_code == 405


def test_unavailable_service_returns_502_and_others_keep_working(
    make_gateway, make_routing_transport, service_apps
) -> None:
    del service_apps["127.0.0.1:8001"]  # the user service is "down"
    client = make_gateway(make_routing_transport(service_apps))

    assert client.get("/api/users").status_code == 502
    assert client.get("/api/products").status_code == 200
