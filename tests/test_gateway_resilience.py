"""Circuit breakers, retries, timeouts and fallbacks through the gateway."""

import httpx
import pytest
from fastapi.testclient import TestClient
from redis.exceptions import ConnectionError as RedisConnectionError

from conftest import ADMIN_PASSWORD, ADMIN_USERNAME, build_test_gateway, login
from gateway.routing.models import ServiceRoute


class Clock:
    def __init__(self) -> None:
        self.now = 1_000_000.0

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


def route(**extra) -> ServiceRoute:
    fields = {"name": "orders", "prefix": "/api/orders", "public": True,
              "instances": [{"url": "http://node0:9000"}, {"url": "http://node1:9000"}],
              "retry": {"backoff_initial_ms": 0}} | extra
    return ServiceRoute(**fields)


class Upstream:
    """Scriptable upstream: ``behaviour(host, request)`` returns a Response or raises."""

    def __init__(self, behaviour) -> None:
        self.behaviour = behaviour
        self.calls: list[tuple[str, str]] = []

    def handler(self, request: httpx.Request) -> httpx.Response:
        self.calls.append((request.method, request.url.host))
        return self.behaviour(request.url.host, request)


@pytest.fixture
def gateway(make_recorder):
    clients: list[TestClient] = []

    def factory(behaviour, *, clock: Clock | None = None, **overrides):
        upstream = Upstream(behaviour)
        app = build_test_gateway(make_recorder(upstream.handler), clock=clock or Clock(),
                                 services=[overrides.pop("service", route())], **overrides)
        client = TestClient(app)
        client.__enter__()
        clients.append(client)
        return client, upstream

    yield factory
    for client in clients:
        client.__exit__(None, None, None)


def refused(request: httpx.Request):
    raise httpx.ConnectError("refused", request=request)


def ok(host, request):
    return httpx.Response(200, json={"host": host})


# --- Retries -------------------------------------------------------------------------------


def test_connection_failure_is_retried_on_another_instance(gateway) -> None:
    client, upstream = gateway(lambda host, req: refused(req) if host == "node0" else ok(host, req))
    response = client.get("/api/orders")
    assert response.status_code == 200 and response.json()["host"] == "node1"
    assert upstream.calls == [("GET", "node0"), ("GET", "node1")]


def test_post_is_retried_when_it_never_reached_the_service(gateway) -> None:
    client, upstream = gateway(lambda host, req: refused(req) if host == "node0" else ok(host, req))
    assert client.post("/api/orders", json={"item": 1}).status_code == 200
    assert [m for m, _ in upstream.calls] == ["POST", "POST"]


def test_post_is_not_retried_after_a_read_timeout(gateway) -> None:
    def slow(host, request):
        raise httpx.ReadTimeout("slow", request=request)

    client, upstream = gateway(slow)
    assert client.post("/api/orders", json={}).status_code == 504
    assert len(upstream.calls) == 1  # it may have executed: never repeat it


def test_get_is_retried_after_a_read_timeout(gateway) -> None:
    def first_slow(host, request):
        if host == "node0":
            raise httpx.ReadTimeout("slow", request=request)
        return ok(host, request)

    client, upstream = gateway(first_slow)
    assert client.get("/api/orders").status_code == 200
    assert len(upstream.calls) == 2


def test_503_is_retried_for_get_then_passed_through(gateway) -> None:
    client, upstream = gateway(lambda host, req: httpx.Response(503, json={"busy": host}))
    response = client.get("/api/orders")
    assert response.status_code == 503
    assert response.json()["busy"] in {"node0", "node1"}  # the service's own error, relayed
    assert len(upstream.calls) == 2
    assert client.app.state.pool.in_flight(client.app.state.service_registry.get("orders")) == 0


def test_503_is_not_retried_for_post(gateway) -> None:
    client, upstream = gateway(lambda host, req: httpx.Response(503))
    assert client.post("/api/orders", json={}).status_code == 503
    assert len(upstream.calls) == 1


def test_500_is_not_retried(gateway) -> None:
    client, upstream = gateway(lambda host, req: httpx.Response(500))
    assert client.get("/api/orders").status_code == 500
    assert len(upstream.calls) == 1


def test_attempts_setting(gateway) -> None:
    client, upstream = gateway(lambda host, req: refused(req), service=route(retry={"attempts": 4, "backoff_initial_ms": 0}))
    assert client.get("/api/orders").status_code == 502
    assert len(upstream.calls) == 4


def test_retries_can_be_disabled_globally(gateway) -> None:
    client, upstream = gateway(lambda host, req: refused(req), retries_enabled=False)
    client.get("/api/orders")
    assert len(upstream.calls) == 1


def test_retry_budget_caps_retries(gateway) -> None:
    service = route(retry={"attempts": 3, "backoff_initial_ms": 0, "budget_ratio": 0, "budget_min_per_window": 2},
                    circuit_breaker={"enabled": False})
    client, upstream = gateway(lambda host, req: refused(req), service=service)
    for _ in range(4):
        client.get("/api/orders")
    assert len(upstream.calls) == 4 + 2  # four first attempts, only two retries in the whole window


def test_total_timeout_stops_retrying(gateway) -> None:
    clock = Clock()

    def slow(host, request):
        clock.advance(3)  # each attempt "takes" 3 seconds
        raise httpx.ReadTimeout("slow", request=request)

    service = route(retry={"attempts": 5, "backoff_initial_ms": 0}, total_timeout_seconds=5)
    client, upstream = gateway(slow, clock=clock, service=service)
    assert client.get("/api/orders").status_code == 504
    assert len(upstream.calls) == 2  # the third attempt would start after the 5 s deadline


def test_attempt_timeout_is_capped_by_the_deadline(gateway) -> None:
    timeouts = []

    def capture(host, request):
        timeouts.append(request.extensions["timeout"]["read"])
        return ok(host, request)

    client, _ = gateway(capture, service=route(timeout_seconds=30, total_timeout_seconds=2))
    client.get("/api/orders")
    assert timeouts == [pytest.approx(2)]


# --- Circuit breaker -------------------------------------------------------------------------------


def breaker_route(**extra) -> ServiceRoute:
    return route(retry={"attempts": 1}, circuit_breaker={"failure_threshold": 3, "recovery_timeout_seconds": 10,
                                                         "success_threshold": 1} | extra)


def test_breaker_opens_and_fails_fast(gateway) -> None:
    client, upstream = gateway(lambda host, req: httpx.Response(500), service=breaker_route())
    assert [client.get("/api/orders").status_code for _ in range(3)] == [500, 500, 500]

    blocked = client.get("/api/orders")
    assert blocked.status_code == 503
    assert blocked.json()["error"]["message"] == "Service 'orders' is temporarily unavailable"
    assert blocked.headers["retry-after"] == "10"
    assert len(upstream.calls) == 3  # the 4th request never left the gateway


def test_client_errors_do_not_open_the_breaker(gateway) -> None:
    client, upstream = gateway(lambda host, req: httpx.Response(404), service=breaker_route())
    assert all(client.get("/api/orders").status_code == 404 for _ in range(10))
    assert len(upstream.calls) == 10


def test_half_open_probe_closes_the_breaker(gateway) -> None:
    clock = Clock()
    healthy = {"value": False}
    client, upstream = gateway(lambda h, r: ok(h, r) if healthy["value"] else httpx.Response(500),
                               clock=clock, service=breaker_route())
    for _ in range(3):
        client.get("/api/orders")
    assert client.get("/api/orders").status_code == 503

    healthy["value"] = True
    clock.advance(10)
    assert client.get("/api/orders").status_code == 200  # the probe
    assert [client.get("/api/orders").status_code for _ in range(3)] == [200, 200, 200]
    circuit = next(c for c in client.app.state.resilience.snapshot() if c["name"] == "orders")
    assert circuit["state"] == "closed"


def test_failed_probe_reopens_for_longer(gateway) -> None:
    clock = Clock()
    client, upstream = gateway(lambda h, r: httpx.Response(500), clock=clock, service=breaker_route())
    for _ in range(3):
        client.get("/api/orders")
    clock.advance(10)
    assert client.get("/api/orders").status_code == 500  # probe fails
    assert client.get("/api/orders").headers["retry-after"] == "20"  # backoff doubled


def test_breakers_are_per_service(make_recorder) -> None:
    stock = ServiceRoute(name="stock", prefix="/api/stock", upstream_url="http://stock:9000", public=True)
    recorder = make_recorder(
        lambda r: httpx.Response(500) if r.url.host.startswith("node") else httpx.Response(200, json={})
    )
    app = build_test_gateway(recorder, clock=Clock(), services=[breaker_route(), stock])
    with TestClient(app) as client:
        for _ in range(3):
            client.get("/api/orders")
        assert client.get("/api/orders").status_code == 503  # orders' circuit is open...
        assert client.get("/api/stock").status_code == 200  # ...stock's is unaffected


# --- Fallbacks -------------------------------------------------------------------------------------


def test_static_fallback_when_the_circuit_is_open(gateway) -> None:
    service = breaker_route().model_dump(mode="json") | {"fallback": {"status_code": 200, "body": {"orders": []},
                                                                      "headers": {"X-Degraded": "true"}}}
    client, upstream = gateway(lambda h, r: httpx.Response(500), service=ServiceRoute(**service))
    for _ in range(3):
        client.get("/api/orders")
    response = client.get("/api/orders")
    assert response.status_code == 200
    assert response.json() == {"orders": []}
    assert response.headers["x-fallback"] == "static" and response.headers["x-degraded"] == "true"


def test_static_fallback_when_every_attempt_fails_to_connect(gateway) -> None:
    service = route(fallback={"body": {"orders": []}})
    client, _ = gateway(lambda h, r: refused(r), service=service)
    response = client.get("/api/orders")
    assert response.status_code == 200 and response.headers["x-fallback"] == "static"


def test_service_errors_are_not_masked_by_static_fallback(gateway) -> None:
    client, _ = gateway(lambda h, r: httpx.Response(503, json={"busy": True}), service=route(fallback={"body": []}))
    assert client.get("/api/orders").status_code == 503


def test_stale_cache_is_served_when_the_service_fails(gateway) -> None:
    clock = Clock()
    state = {"up": True, "n": 0}

    def behaviour(host, request):
        if not state["up"]:
            raise httpx.ConnectError("down", request=request)
        state["n"] += 1
        return httpx.Response(200, json={"version": state["n"]})

    service = route(cache_ttl_seconds=1, cache_stale_if_error_seconds=300, cache_scope="shared")
    client, _ = gateway(behaviour, clock=clock, service=service)
    assert client.get("/api/orders").json() == {"version": 1}

    import time as real_time
    real_time.sleep(1.05)  # let the entry pass its 1 s TTL (cache ages use wall-clock time)
    state["up"] = False

    response = client.get("/api/orders")
    assert response.status_code == 200
    assert response.json() == {"version": 1}
    assert response.headers["x-cache"] == "STALE" and response.headers["x-fallback"] == "stale-cache"


def test_stale_cache_also_covers_5xx(gateway) -> None:
    state = {"status": 200}

    def behaviour(host, request):
        return httpx.Response(state["status"], json={"status": state["status"]})

    service = route(cache_ttl_seconds=1, cache_stale_if_error_seconds=300, cache_scope="shared")
    client, _ = gateway(behaviour, service=service)
    client.get("/api/orders")
    import time as real_time
    real_time.sleep(1.05)
    state["status"] = 503
    response = client.get("/api/orders")
    assert response.status_code == 200 and response.headers["x-fallback"] == "stale-cache"


def test_fresh_entries_are_not_treated_as_stale(gateway) -> None:
    client, upstream = gateway(ok, service=route(cache_ttl_seconds=60, cache_stale_if_error_seconds=60,
                                                 cache_scope="shared"))
    client.get("/api/orders")
    assert client.get("/api/orders").headers["x-cache"] == "HIT"


# --- Redis circuit breaker ----------------------------------------------------------------------------


def test_redis_breaker_stops_calling_a_failing_redis(make_recorder) -> None:
    import fakeredis

    clock = Clock()
    server = fakeredis.FakeServer()
    app = build_test_gateway(make_recorder(lambda r: httpx.Response(200, json={})), clock=clock,
                             redis_client=fakeredis.FakeAsyncRedis(server=server), services=[route()],
                             redis_circuit_failure_threshold=3)
    with TestClient(app) as client:
        limiter = client.app.state.rate_limits.limiter
        original, calls = limiter.hit, []

        async def counting_hit(*args, **kwargs):
            calls.append(1)
            return await original(*args, **kwargs)

        limiter.hit = counting_hit
        server.connected = False  # Redis goes down for every caller (limiter, abuse checks, cache)

        assert all(client.get("/api/orders").status_code == 200 for _ in range(10))  # fail open
        reached_redis = len(calls)
        assert reached_redis <= 2  # the breaker opened within the first couple of requests
        redis_circuit = next(c for c in client.app.state.resilience.snapshot() if c["name"] == "redis")
        assert redis_circuit["state"] == "open"

        for _ in range(10):
            client.get("/api/orders")
        assert len(calls) == reached_redis  # while open, Redis is not called at all

        server.connected = True
        clock.advance(6)  # after the recovery period a probe succeeds and closes it
        client.get("/api/orders")
        assert next(c for c in client.app.state.resilience.snapshot() if c["name"] == "redis")["state"] == "closed"
        assert "x-ratelimit-limit" in client.get("/api/orders").headers  # limits are back


# --- Admin ---------------------------------------------------------------------------------------------


def test_admin_can_inspect_and_reset_circuits(gateway) -> None:
    client, _ = gateway(lambda h, r: httpx.Response(500), service=breaker_route())
    for _ in range(3):
        client.get("/api/orders")
    admin = login(client, ADMIN_USERNAME, ADMIN_PASSWORD)

    circuits = {c["name"]: c for c in client.get("/admin/circuits", headers=admin).json()}
    assert circuits["orders"]["state"] == "open" and circuits["orders"]["times_opened"] == 1
    assert "redis" in circuits

    reset = client.post("/admin/circuits/orders/reset", headers=admin)
    assert reset.status_code == 200 and reset.json()["state"] == "closed"
    assert client.post("/admin/circuits/nope/reset", headers=admin).status_code == 404
    assert client.get("/admin/circuits").status_code == 401
