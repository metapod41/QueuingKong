"""Load balancing, health and throttling through the gateway."""

from collections import Counter

import httpx
import pytest
from fastapi.testclient import TestClient

from gateway.routing.models import ServiceRoute


def multi(strategy: str = "round_robin", weights: tuple[int, ...] = (1, 1, 1), **extra) -> ServiceRoute:
    return ServiceRoute(
        name="catalog",
        prefix="/api/catalog",
        instances=[{"url": f"http://node{i}:900{i}/catalog", "weight": w} for i, w in enumerate(weights)],
        load_balancing=strategy,
        public=True,
        **extra,
    )


def hosts(recorder) -> Counter:
    return Counter(r.url.host for r in recorder.requests if r.url.path != "/health")


def test_round_robin_spreads_requests(make_gateway, recorder) -> None:
    client = make_gateway(recorder, as_admin=False, services=[multi()])
    for _ in range(9):
        assert client.get("/api/catalog/items").status_code == 200
    assert hosts(recorder) == {"node0": 3, "node1": 3, "node2": 3}
    assert {str(r.url.path) for r in recorder.requests} == {"/catalog/items"}  # prefix still replaced


def test_weighted_round_robin(make_gateway, recorder) -> None:
    client = make_gateway(recorder, as_admin=False, services=[multi("weighted_round_robin", (3, 1, 1))])
    for _ in range(10):
        client.get("/api/catalog")
    assert hosts(recorder) == {"node0": 6, "node1": 2, "node2": 2}


def test_least_connections_avoids_a_busy_instance(make_gateway, recorder) -> None:
    client = make_gateway(recorder, as_admin=False, services=[multi("least_connections", (1, 1))])
    pool = client.app.state.pool
    route = client.app.state.service_registry.get("catalog")
    busy = [pool.acquire(route) for _ in range(2)]  # simulate two long requests: one per node...
    busy.append(pool.acquire(route))  # ...and a third on node0 (ties rotate: node0, node1, node0)

    for _ in range(3):
        client.get("/api/catalog")

    # node1 had fewer in flight, so it gets the first new request.
    assert recorder.requests[0].url.host == "node1"
    for lease in busy:
        lease.release()


def test_in_flight_returns_to_zero(make_gateway, make_recorder) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.host == "node1":
            raise httpx.ConnectError("refused", request=request)
        return httpx.Response(200, content=b"x" * 10_000)

    client = make_gateway(make_recorder(handler), as_admin=False, services=[multi(weights=(1, 1))])
    codes = [client.get("/api/catalog").status_code for _ in range(4)]

    # Requests that hit node1 fail to connect and are retried on node0 (Brick 6).
    assert codes == [200] * 4
    route = client.app.state.service_registry.get("catalog")
    assert client.app.state.pool.in_flight(route) == 0  # released after streaming, errors and retries

    # Without retries, the connection failures reach the client; the leases are still released.
    no_retry = multi(weights=(1, 1), retry={"attempts": 1})
    client = make_gateway(make_recorder(handler), as_admin=False, services=[no_retry])
    assert sorted(client.get("/api/catalog").status_code for _ in range(4)) == [200, 200, 502, 502]
    assert client.app.state.pool.in_flight(client.app.state.service_registry.get("catalog")) == 0


def test_unhealthy_instances_receive_no_traffic(make_gateway, recorder) -> None:
    client = make_gateway(recorder, as_admin=False, services=[multi()])
    pool, route = client.app.state.pool, client.app.state.service_registry.get("catalog")
    for _ in range(pool.unhealthy_threshold):
        pool.record_check(route, route.instances[1], ok=False)

    for _ in range(6):
        client.get("/api/catalog")
    assert hosts(recorder) == {"node0": 3, "node2": 3}


def test_all_unhealthy_is_503(make_gateway, recorder) -> None:
    client = make_gateway(recorder, as_admin=False, services=[multi(weights=(1,))])
    pool, route = client.app.state.pool, client.app.state.service_registry.get("catalog")
    for _ in range(pool.unhealthy_threshold):
        pool.record_check(route, route.instances[0], ok=False)

    response = client.get("/api/catalog")
    assert response.status_code == 503
    assert response.headers["retry-after"] == "5"
    assert response.json()["error"]["message"] == "Service 'catalog' has no healthy instances"
    assert recorder.requests == []


def test_passive_failures_eject_a_dead_instance(make_gateway, make_recorder) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.host == "node1":
            raise httpx.ConnectError("refused", request=request)
        return httpx.Response(200)

    # Health checks on (so passive ejection is allowed) but slow, to keep the test deterministic.
    client = make_gateway(
        make_recorder(handler), as_admin=False, services=[multi(weights=(1, 1))],
        health_check_enabled=True, health_check_interval_seconds=300,
    )
    codes = [client.get("/api/catalog").status_code for _ in range(8)]

    # Requests that land on node1 are retried on node0, so clients never see
    # the failures; the failed attempts still eject node1.
    assert codes == [200] * 8
    state = client.app.state.pool.state("catalog", "http://node1:9001/catalog")
    assert not state.healthy
    assert state.last_error.startswith("request:")  # ejected by real traffic, not only by probes


def test_active_health_checks_through_the_gateway(make_gateway, make_recorder) -> None:
    healthy = {"node0": True, "node1": False}

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/health":
            return httpx.Response(200 if healthy[request.url.host] else 503)
        return httpx.Response(200)

    recorder = make_recorder(handler)
    client = make_gateway(
        recorder, as_admin=False, services=[multi(weights=(1, 1))],
        health_check_enabled=True, health_check_interval_seconds=300, health_check_unhealthy_threshold=1,
        health_check_healthy_threshold=1,
    )
    checker = client.app.state.health_checker
    client.portal.call(checker.run_once)  # one deterministic round, on the app's event loop

    for _ in range(4):
        client.get("/api/catalog")
    assert hosts(recorder) == {"node0": 4}

    healthy["node1"] = True
    client.portal.call(checker.run_once)
    recorder.requests.clear()
    for _ in range(4):
        client.get("/api/catalog")
    assert hosts(recorder) == {"node0": 2, "node1": 2}


def test_concurrency_cap_throttles_the_service(make_gateway, recorder) -> None:
    client = make_gateway(recorder, as_admin=False, services=[multi(max_concurrent_requests=2)])
    pool, route = client.app.state.pool, client.app.state.service_registry.get("catalog")
    held = [pool.acquire(route), pool.acquire(route)]

    response = client.get("/api/catalog")
    assert response.status_code == 503
    assert response.headers["retry-after"] == "1"
    assert response.json()["error"]["message"] == "Service 'catalog' is at capacity"

    held[0].release()
    assert client.get("/api/catalog").status_code == 200
    held[1].release()


def test_admin_instances_endpoint(make_gateway, recorder) -> None:
    client = make_gateway(recorder, services=[multi(weights=(2, 1))])
    pool, route = client.app.state.pool, client.app.state.service_registry.get("catalog")
    for _ in range(pool.unhealthy_threshold):
        pool.record_check(route, route.instances[1], ok=False, error="HTTP 500")

    rows = client.get("/admin/services/catalog/instances").json()
    assert [(row["url"], row["weight"], row["healthy"]) for row in rows] == [
        ("http://node0:9000/catalog", 2, True),
        ("http://node1:9001/catalog", 1, False),
    ]
    assert rows[1]["last_error"] == "HTTP 500"
    assert client.get("/admin/services/nope/instances").status_code == 404


def test_register_multi_instance_route_via_admin(make_gateway, recorder) -> None:
    client = make_gateway(recorder)
    body = {
        "name": "search",
        "prefix": "/api/search",
        "instances": [{"url": "http://s1:9000"}, {"url": "http://s2:9000", "weight": 2}],
        "load_balancing": "weighted_round_robin",
    }
    assert client.post("/admin/services", json=body).status_code == 201
    for _ in range(3):
        client.get("/api/search")
    assert hosts(recorder) == {"s1": 1, "s2": 2}


@pytest.mark.parametrize(
    "body",
    [
        {"name": "x", "prefix": "/x"},  # no upstream at all
        {"name": "x", "prefix": "/x", "upstream_url": "http://a", "instances": [{"url": "http://b"}]},
        {"name": "x", "prefix": "/x", "instances": [{"url": "http://a"}, {"url": "http://a/"}]},
        {"name": "x", "prefix": "/x", "instances": [{"url": "http://a", "weight": 0}]},
        {"name": "x", "prefix": "/x", "upstream_url": "http://a", "load_balancing": "random"},
        {"name": "x", "prefix": "/x", "upstream_url": "http://a", "max_concurrent_requests": 0},
    ],
)
def test_invalid_multi_instance_routes(make_gateway, body: dict) -> None:
    assert make_gateway().post("/admin/services", json=body).status_code == 422


def test_real_services_behind_two_instances(make_gateway, service_apps, make_routing_transport) -> None:
    """Two real product-service apps behind one route: data lives per instance (until Brick 7)."""
    from services.product_service.config import ProductServiceSettings
    from services.product_service.main import build_app as build_product

    second = build_product(ProductServiceSettings(_env_file=None, seed_demo_data=False))
    apps = service_apps | {"127.0.0.1:8012": second}
    route = ServiceRoute(
        name="product-service", prefix="/api/products",
        instances=[{"url": "http://127.0.0.1:8002/products"}, {"url": "http://127.0.0.1:8012/products"}],
    )
    client = make_gateway(make_routing_transport(apps), services=[route])

    ids = [client.post("/api/products", json={"name": f"P{i}", "price": "1.00"}).json()["id"] for i in range(4)]
    assert ids == [1, 1, 2, 2]  # alternating instances, each with its own in-memory store
