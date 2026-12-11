"""Concurrency through the whole gateway, with real concurrent requests and async upstreams."""

import asyncio
import contextlib
import json
import time

import httpx
import pytest

from conftest import build_test_gateway
from gateway.routing.models import ServiceRoute

ROUTE = ServiceRoute(name="slow", prefix="/api/slow", upstream_url="http://slow:9000", public=True)


class AsyncUpstream(httpx.AsyncBaseTransport):
    """An upstream that really takes time (asyncio.sleep), counts calls and notices cancellation."""

    def __init__(self, delay: float = 0.1, status: int = 200) -> None:
        self.delay = delay
        self.status = status
        self.calls = 0
        self.concurrent = 0
        self.peak = 0
        self.cancelled = 0

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        self.calls += 1
        self.concurrent += 1
        self.peak = max(self.peak, self.concurrent)
        try:
            await asyncio.sleep(self.delay)
        except asyncio.CancelledError:
            self.cancelled += 1
            raise
        finally:
            self.concurrent -= 1
        # An *unread* stream, like a real transport returns (a Response built
        # with json=... is read eagerly and can't be streamed by the proxy).
        body = json.dumps({"call": self.calls}).encode()
        return httpx.Response(self.status, headers={"content-type": "application/json"}, stream=_Once(body))


class _Once(httpx.AsyncByteStream):
    def __init__(self, body: bytes) -> None:
        self._body = body

    async def __aiter__(self):
        yield self._body


@contextlib.asynccontextmanager
async def running_gateway(upstream: httpx.AsyncBaseTransport, **overrides):
    """The gateway app with its lifespan running, plus an async client for concurrent requests."""
    app = build_test_gateway(upstream, services=[overrides.pop("route", ROUTE)],
                             rate_limit_enabled=False, abuse_detection_enabled=False, **overrides)
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://gw", timeout=30) as client:
            yield app, client


# --- Async concurrency ---------------------------------------------------------------------------


async def test_requests_are_processed_concurrently() -> None:
    upstream = AsyncUpstream(delay=0.2)
    async with running_gateway(upstream) as (app, client):
        started = time.perf_counter()
        responses = await asyncio.gather(*(client.get("/api/slow") for _ in range(50)))
        elapsed = time.perf_counter() - started

    assert all(r.status_code == 200 for r in responses)
    assert upstream.peak == 50  # all 50 upstream calls overlapped...
    assert elapsed < 1.5  # ...so 50 x 0.2 s of waiting took far less than 10 s


async def test_admission_limit_bounds_in_flight_requests() -> None:
    upstream = AsyncUpstream(delay=0.05)
    async with running_gateway(upstream, max_in_flight_requests=5, admission_queue_size=100,
                               admission_queue_timeout_ms=5000) as (app, client):
        responses = await asyncio.gather(*(client.get("/api/slow") for _ in range(40)))
        stats = app.state.admission.snapshot()

    assert all(r.status_code == 200 for r in responses)  # queued, not rejected
    assert upstream.peak == 5 and stats["peak_in_use"] == 5
    assert stats["peak_waiting"] > 0 and stats["in_use"] == 0


async def test_overload_is_shed_fast_with_503() -> None:
    upstream = AsyncUpstream(delay=0.3)
    async with running_gateway(upstream, max_in_flight_requests=2, admission_queue_size=0) as (app, client):
        responses = await asyncio.gather(*(client.get("/api/slow") for _ in range(10)))

    codes = sorted(r.status_code for r in responses)
    assert codes == [200, 200] + [503] * 8
    shed = next(r for r in responses if r.status_code == 503)
    assert shed.json()["error"]["message"] == "Gateway is overloaded; retry shortly"
    assert shed.headers["retry-after"] == "1"
    assert upstream.calls == 2


async def test_queue_wait_timeout_sheds_load() -> None:
    upstream = AsyncUpstream(delay=0.5)
    async with running_gateway(upstream, max_in_flight_requests=1, admission_queue_size=10,
                               admission_queue_timeout_ms=50) as (app, client):
        first = asyncio.create_task(client.get("/api/slow"))
        await asyncio.sleep(0.05)
        started = time.perf_counter()
        waited = await client.get("/api/slow")
        assert waited.status_code == 503 and time.perf_counter() - started < 0.4
        assert (await first).status_code == 200
        assert app.state.admission.snapshot()["timed_out"] == 1


# --- Deadlines -------------------------------------------------------------------------------------------


async def test_route_deadline_is_enforced_even_without_httpx_timeouts() -> None:
    upstream = AsyncUpstream(delay=5)  # a MockTransport ignores httpx timeouts: only the deadline can stop it
    route = ROUTE.model_copy(update={"total_timeout_seconds": 0.3})
    async with running_gateway(upstream, route=route) as (app, client):
        started = time.perf_counter()
        response = await client.get("/api/slow")
        elapsed = time.perf_counter() - started
        in_flight = app.state.pool.in_flight(route)

    assert response.status_code == 504
    assert 0.25 < elapsed < 1.5
    assert upstream.cancelled == 1  # the upstream call was actually cancelled
    assert in_flight == 0


async def test_gateway_default_deadline_applies_to_routes_without_one() -> None:
    upstream = AsyncUpstream(delay=5)
    async with running_gateway(upstream, request_timeout_seconds=0.3) as (app, client):
        started = time.perf_counter()
        assert (await client.get("/api/slow")).status_code == 504
        assert time.perf_counter() - started < 1.5


# --- Request coalescing ------------------------------------------------------------------------------------

CACHED = ROUTE.model_copy(update={"cache_ttl_seconds": 60, "cache_scope": "shared"})


async def test_concurrent_misses_make_one_upstream_call() -> None:
    upstream = AsyncUpstream(delay=0.2)
    async with running_gateway(upstream, route=CACHED) as (app, client):
        responses = await asyncio.gather(*(client.get("/api/slow") for _ in range(20)))
        flights = app.state.pipeline.flights.snapshot()

    assert all(r.status_code == 200 for r in responses)
    assert {r.json()["call"] for r in responses} == {1}  # everyone got the leader's response
    assert upstream.calls == 1
    assert flights["led"] == 1 and flights["coalesced"] == 19 and flights["in_flight"] == 0


async def test_without_coalescing_every_miss_goes_upstream() -> None:
    upstream = AsyncUpstream(delay=0.2)
    async with running_gateway(upstream, route=CACHED, request_coalescing_enabled=False) as (app, client):
        await asyncio.gather(*(client.get("/api/slow") for _ in range(20)))
    assert upstream.calls == 20  # the stampede coalescing prevents


async def test_followers_fetch_themselves_when_the_leader_gets_nothing_cacheable() -> None:
    upstream = AsyncUpstream(delay=0.1, status=503)
    route = CACHED.model_copy(update={"retry": CACHED.retry.model_copy(update={"attempts": 1})})
    async with running_gateway(upstream, route=route) as (app, client):
        responses = await asyncio.gather(*(client.get("/api/slow") for _ in range(5)))
        in_flight = app.state.pipeline.flights.snapshot()["in_flight"]

    assert all(r.status_code == 503 for r in responses)  # nobody hangs; each got an answer
    assert upstream.calls == 5
    assert in_flight == 0


# --- Client disconnects ------------------------------------------------------------------------------------


async def test_client_disconnect_cancels_the_upstream_call() -> None:
    upstream = AsyncUpstream(delay=5)
    app = build_test_gateway(upstream, services=[ROUTE], rate_limit_enabled=False, abuse_detection_enabled=False)
    sent: list[dict] = []
    leave = asyncio.Event()
    messages = [{"type": "http.request", "body": b"", "more_body": False}]

    async def receive() -> dict:
        if messages:
            return messages.pop(0)
        await leave.wait()
        return {"type": "http.disconnect"}

    async def send(message: dict) -> None:
        sent.append(message)

    scope = {"type": "http", "asgi": {"version": "3.0", "spec_version": "2.4"}, "http_version": "1.1",
             "method": "GET", "scheme": "http", "path": "/api/slow", "raw_path": b"/api/slow",
             "query_string": b"", "root_path": "", "headers": [(b"host", b"gw")],
             "client": ("203.0.113.5", 5000), "server": ("gw", 80)}

    async with app.router.lifespan_context(app):
        app_call = asyncio.create_task(app(scope, receive, send))
        await asyncio.sleep(0.1)  # the upstream call is now in progress
        started = time.perf_counter()
        leave.set()  # the client gives up
        await asyncio.wait_for(app_call, 2)
        elapsed = time.perf_counter() - started
        await app.state.usage.flush()

        assert upstream.cancelled == 1  # the upstream request was abandoned...
        assert elapsed < 0.5  # ...immediately, not after the 5 s upstream delay
        assert sent == []  # nothing was sent to the departed client
        assert app.state.pool.in_flight(ROUTE) == 0
        assert app.state.admission.in_use == 0
        assert [r.status_code for r in app.state.storage.usage.records] == [499]


# --- Runtime view ----------------------------------------------------------------------------------------


def test_runtime_endpoint_reports_state(make_gateway) -> None:
    client = make_gateway(services=[ROUTE])
    body = client.get("/admin/runtime").json()
    assert body["admission"]["limit"] == 1000
    assert body["event_loop"]["warn_threshold_ms"] == 100
    assert body["request_coalescing"] == {"in_flight": 0, "led": 0, "coalesced": 0}
    assert body["upstream_pool"]["in_flight_by_service"] == {"slow": 0}
    assert body["upstream_pool"]["client_shards"] == 8  # GATEWAY_UPSTREAM_CLIENT_SHARDS default
    assert "loop-lag-monitor" in body["background_tasks"]
    assert make_gateway(as_admin=False).get("/admin/runtime").status_code == 401


@pytest.mark.parametrize("bad", [{"max_in_flight_requests": 0}, {"request_timeout_seconds": 0}])
def test_invalid_concurrency_settings(bad) -> None:
    from pydantic import ValidationError

    from gateway.config import GatewaySettings

    with pytest.raises(ValidationError):
        GatewaySettings(_env_file=None, **bad)


def test_missing_sniffio_is_reported(monkeypatch, caplog):
    """A missing sniffio makes httpcore search sys.path per request; startup must say so."""
    import sys

    from gateway.main import warn_if_sniffio_missing

    monkeypatch.setitem(sys.modules, "sniffio", None)  # makes `import sniffio` raise ImportError
    with caplog.at_level("WARNING", logger="gateway.main"):
        assert warn_if_sniffio_missing() is False
    assert "sniffio is not installed" in caplog.text
