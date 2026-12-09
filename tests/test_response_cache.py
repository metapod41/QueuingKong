"""Redis response caching: rules, isolation, invalidation, failure handling."""

import time
from uuid import uuid4

import fakeredis
import httpx
import pytest
from fastapi.testclient import TestClient
from starlette.requests import Request

from conftest import build_test_gateway, login
from gateway.auth.models import Principal, Role
from gateway.caching.cache import CachedResponse, ResponseCache, request_cache_mode, response_is_cacheable
from gateway.routing.models import ServiceRoute

CACHED = ServiceRoute(name="catalog", prefix="/api/catalog", upstream_url="http://cat:9000", public=True,
                      cache_ttl_seconds=60, cache_scope="shared")
PER_USER = ServiceRoute(name="profile", prefix="/api/profile", upstream_url="http://prof:9000",
                        cache_ttl_seconds=60)


def make_request(method: str = "GET", path: str = "/api/catalog", query: str = "", headers=()) -> Request:
    return Request({
        "type": "http", "method": method, "path": path, "raw_path": path.encode(),
        "query_string": query.encode(), "headers": [(k.lower().encode(), v.encode()) for k, v in headers],
    })


def principal(user: str = "u1", *roles: Role) -> Principal:
    return Principal(user_id=uuid4() if user == "random" else _ids.setdefault(user, uuid4()), username=user,
                     roles=frozenset(roles or {Role.USER}), auth_method="jwt")


_ids: dict = {}


# --- Rules ------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("method", "headers", "mode"),
    [
        ("GET", (), "normal"),
        ("POST", (), "off"),
        ("HEAD", (), "off"),
        ("GET", (("Cache-Control", "no-store"),), "off"),
        ("GET", (("Cache-Control", "no-cache"),), "refresh"),
        ("GET", (("Cache-Control", "max-age=0, no-cache"),), "refresh"),
        ("GET", (("Pragma", "no-cache"),), "refresh"),
    ],
)
def test_request_cache_mode(method: str, headers, mode: str) -> None:
    assert request_cache_mode(CACHED, make_request(method, headers=headers)) == mode


def test_uncached_route_is_off() -> None:
    plain = ServiceRoute(name="p", prefix="/p", upstream_url="http://p")
    assert request_cache_mode(plain, make_request()) == "off"


@pytest.mark.parametrize(
    ("status", "headers", "cacheable"),
    [
        (200, [("content-type", "application/json")], True),
        (200, [("vary", "Accept-Encoding")], True),
        (201, [], False),
        (404, [], False),
        (200, [("set-cookie", "s=1")], False),
        (200, [("cache-control", "private, max-age=60")], False),
        (200, [("cache-control", "no-store")], False),
        (200, [("cache-control", "no-cache")], False),
        (200, [("vary", "*")], False),
        (200, [("vary", "Authorization")], False),
    ],
)
def test_response_is_cacheable(status: int, headers, cacheable: bool) -> None:
    assert response_is_cacheable(status, headers) is cacheable


def test_fingerprint_isolation() -> None:
    fp = ResponseCache.fingerprint
    base = fp(PER_USER, make_request(path="/api/profile"), principal("alice"))
    assert base != fp(PER_USER, make_request(path="/api/profile"), principal("bob"))  # per user
    assert base != fp(PER_USER, make_request(path="/api/profile"), principal("alice", Role.ADMIN))  # per roles
    assert base != fp(PER_USER, make_request(path="/api/profile", query="x=1"), principal("alice"))
    assert base != fp(PER_USER, make_request(path="/api/profile", headers=(("Accept-Encoding", "gzip"),)),
                      principal("alice"))
    shared = fp(CACHED, make_request(), principal("alice"))
    assert shared == fp(CACHED, make_request(), principal("bob")) == fp(CACHED, make_request(), None)


def test_cached_response_round_trip_and_headers() -> None:
    original = CachedResponse(200, [("content-type", "text/plain"), ("content-length", "999"), ("date", "x")],
                              b"\x00binary\xff", time.time() - 5)
    restored = CachedResponse.loads(original.dumps())
    assert restored == original
    headers = dict((k.decode(), v.decode()) for k, v in restored.to_response().raw_headers)
    assert headers["content-length"] == str(len(b"\x00binary\xff"))  # recomputed, not the stored 999
    assert "date" not in headers
    assert headers["x-cache"] == "HIT"
    assert int(headers["age"]) >= 5


# --- Store: versions, races, failures (fake and real Redis) -------------------------------------------


@pytest.fixture
async def cache(redis):
    store = ResponseCache(redis, prefix=f"qk:test-cache:{uuid4().hex[:8]}", max_body_bytes=1024)
    yield store
    async for key in redis.scan_iter(match=f"{store._prefix}:*"):
        await redis.delete(key)


async def test_store_then_hit(cache) -> None:
    request = make_request()
    slot = await cache.lookup(CACHED, request, None, read=True)
    assert slot.hit is None
    await cache.store(slot, CachedResponse(200, [], b"hello", time.time()), ttl_seconds=60)
    assert (await cache.lookup(CACHED, request, None, read=True)).hit.body == b"hello"


async def test_invalidate_makes_entries_unreachable(cache) -> None:
    request = make_request()
    slot = await cache.lookup(CACHED, request, None, read=True)
    await cache.store(slot, CachedResponse(200, [], b"old", time.time()), ttl_seconds=60)

    assert await cache.invalidate("catalog") == 1
    assert (await cache.lookup(CACHED, request, None, read=True)).hit is None


async def test_fill_started_before_invalidation_is_not_served(cache) -> None:
    """The race: lookup (miss) -> invalidation -> the slow fill arrives with stale data."""
    request = make_request()
    slot = await cache.lookup(CACHED, request, None, read=True)  # before the write
    await cache.invalidate("catalog")  # a write lands while the upstream is still answering
    await cache.store(slot, CachedResponse(200, [], b"stale", time.time()), ttl_seconds=60)

    assert (await cache.lookup(CACHED, request, None, read=True)).hit is None


async def test_entries_expire(cache) -> None:
    request = make_request()
    slot = await cache.lookup(CACHED, request, None, read=True)
    await cache.store(slot, CachedResponse(200, [], b"x", time.time()), ttl_seconds=1)
    assert (await cache.lookup(CACHED, request, None, read=True)).hit is not None
    import asyncio

    await asyncio.sleep(1.1)
    assert (await cache.lookup(CACHED, request, None, read=True)).hit is None


async def test_bodies_over_the_limit_are_not_stored(cache) -> None:
    slot = await cache.lookup(CACHED, make_request(), None, read=True)
    await cache.store(slot, CachedResponse(200, [], b"x" * 2048, time.time()), ttl_seconds=60)
    assert (await cache.lookup(CACHED, make_request(), None, read=True)).hit is None


async def test_cache_fails_open_when_redis_is_down() -> None:
    server = fakeredis.FakeServer()
    cache = ResponseCache(fakeredis.FakeAsyncRedis(server=server), prefix="qk:c", max_body_bytes=1024)
    server.connected = False
    assert await cache.lookup(CACHED, make_request(), None, read=True) is None
    assert await cache.invalidate("catalog") is None


# --- Through the gateway --------------------------------------------------------------------------------


@pytest.fixture
def counting(make_recorder):
    counter = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        counter["n"] += 1
        return httpx.Response(200, json={"n": counter["n"], "user": request.headers.get("x-user-name")})

    return make_recorder(handler), counter


def test_second_get_is_served_from_cache(make_gateway, counting) -> None:
    recorder, counter = counting
    client = make_gateway(recorder, as_admin=False, services=[CACHED])

    first, second = client.get("/api/catalog/items"), client.get("/api/catalog/items")

    assert first.headers["x-cache"] == "MISS" and second.headers["x-cache"] == "HIT"
    assert first.json() == second.json() == {"n": 1, "user": None}
    assert counter["n"] == 1
    assert "age" in second.headers
    assert second.headers["x-ratelimit-remaining"]  # still rate limited, even from cache


def test_different_paths_and_queries_are_separate(make_gateway, counting) -> None:
    recorder, counter = counting
    client = make_gateway(recorder, as_admin=False, services=[CACHED])
    for url in ["/api/catalog/a", "/api/catalog/b", "/api/catalog/a?page=2", "/api/catalog/a"]:
        client.get(url)
    assert counter["n"] == 3


def test_per_user_scope_never_shares_responses(make_gateway, counting) -> None:
    recorder, counter = counting
    client = make_gateway(recorder, as_admin=False, services=[PER_USER])
    for name in ("alice", "bobby"):
        client.post("/auth/register", json={"username": name, "password": "long-secret-pass-1"})
    alice, bob = login(client, "alice", "long-secret-pass-1"), login(client, "bobby", "long-secret-pass-1")

    assert client.get("/api/profile", headers=alice).json()["user"] == "alice"
    assert client.get("/api/profile", headers=bob).json()["user"] == "bobby"  # not alice's cached copy
    assert client.get("/api/profile", headers=alice).headers["x-cache"] == "HIT"
    assert counter["n"] == 2


def test_successful_write_invalidates_the_route(make_gateway, counting) -> None:
    recorder, counter = counting
    client = make_gateway(recorder, services=[CACHED])  # admin, so writes are allowed
    client.get("/api/catalog")
    assert client.get("/api/catalog").headers["x-cache"] == "HIT"

    client.post("/api/catalog", json={"name": "new"})

    assert client.get("/api/catalog").headers["x-cache"] == "MISS"


def test_failed_write_does_not_invalidate(make_gateway, make_recorder) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(422 if request.method == "POST" else 200, json={})

    client = make_gateway(make_recorder(handler), services=[CACHED])
    client.get("/api/catalog")
    client.post("/api/catalog", json={})
    assert client.get("/api/catalog").headers["x-cache"] == "HIT"


def test_client_no_cache_refreshes_and_no_store_bypasses(make_gateway, counting) -> None:
    recorder, counter = counting
    client = make_gateway(recorder, as_admin=False, services=[CACHED])
    client.get("/api/catalog")

    refreshed = client.get("/api/catalog", headers={"Cache-Control": "no-cache"})
    assert refreshed.headers["x-cache"] == "MISS" and refreshed.json()["n"] == 2
    assert client.get("/api/catalog").json()["n"] == 2  # the refresh replaced the entry

    bypass = client.get("/api/catalog", headers={"Cache-Control": "no-store"})
    assert "x-cache" not in bypass.headers and bypass.json()["n"] == 3


def test_uncacheable_responses_are_not_stored(make_gateway, make_recorder) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/cookie"):
            return httpx.Response(200, headers={"Set-Cookie": "session=abc"}, json={})
        if request.url.path.endswith("/private"):
            return httpx.Response(200, headers={"Cache-Control": "private"}, json={})
        return httpx.Response(404, json={})

    client = make_gateway(make_recorder(handler), as_admin=False, services=[CACHED])
    for path in ["/api/catalog/cookie", "/api/catalog/private", "/api/catalog/missing"]:
        client.get(path)
        assert client.get(path).headers["x-cache"] == "MISS", path


def test_admin_invalidation_and_route_replacement(make_gateway, counting) -> None:
    recorder, counter = counting
    client = make_gateway(recorder, services=[CACHED])
    client.get("/api/catalog")

    assert client.delete("/admin/cache/catalog").status_code == 204
    assert client.get("/api/catalog").headers["x-cache"] == "MISS"
    assert client.delete("/admin/cache/unknown").status_code == 404

    client.get("/api/catalog")  # cached again
    replacement = CACHED.model_dump(mode="json") | {"upstream_url": None, "instances": [{"url": "http://cat-v2:9000"}]}
    assert client.put("/admin/services/catalog", json=replacement).status_code == 200
    assert client.get("/api/catalog").headers["x-cache"] == "MISS"  # nothing from the old upstream


def test_cache_disabled_globally(make_gateway, counting) -> None:
    recorder, counter = counting
    client = make_gateway(recorder, as_admin=False, services=[CACHED], cache_enabled=False)
    client.get("/api/catalog"), client.get("/api/catalog")
    assert counter["n"] == 2


def test_gateway_keeps_serving_when_cache_redis_is_down(counting) -> None:
    recorder, counter = counting
    server = fakeredis.FakeServer()
    app = build_test_gateway(recorder, redis_client=fakeredis.FakeAsyncRedis(server=server), services=[CACHED])
    with TestClient(app) as client:
        server.connected = False
        assert [client.get("/api/catalog").status_code for _ in range(2)] == [200, 200]
    assert counter["n"] == 2
