"""Proxy mechanics, verified against a recording upstream mock."""

import httpx
import pytest
from fastapi.testclient import TestClient

from gateway.routing.models import ServiceRoute
from gateway.routing.proxy import rewrite_location
from gateway.routing.registry import RouteMatch

# --- What gets forwarded -----------------------------------------------------


@pytest.mark.parametrize("method", ["GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"])
def test_method_is_forwarded(mocked_gateway: TestClient, recorder, method: str) -> None:
    response = mocked_gateway.request(method, "/api/users/7")

    assert response.status_code == 200
    assert recorder.last.method == method
    assert str(recorder.last.url) == "http://127.0.0.1:8001/users/7"


def test_head_is_forwarded_without_a_body(mocked_gateway: TestClient, recorder) -> None:
    response = mocked_gateway.head("/api/users")
    assert response.status_code == 200
    assert recorder.last.method == "HEAD"
    assert response.content == b""


def test_raw_query_string_is_forwarded_verbatim(mocked_gateway: TestClient, recorder) -> None:
    mocked_gateway.get("/api/products?b=2&a=1&a=3&q=hello%20world&empty=")
    assert recorder.last.url.query == b"b=2&a=1&a=3&q=hello%20world&empty="


def test_encoded_path_is_forwarded_without_decoding(mocked_gateway: TestClient, recorder) -> None:
    mocked_gateway.get("/api/users/a%2Fb%20c")
    assert recorder.last.url.raw_path == b"/users/a%2Fb%20c"


def test_body_and_content_type_are_forwarded(mocked_gateway: TestClient, recorder) -> None:
    mocked_gateway.post("/api/notifications", content=b'{"a": 1}', headers={"Content-Type": "application/json"})

    assert recorder.last.content == b'{"a": 1}'
    assert recorder.last.headers["content-type"] == "application/json"
    assert recorder.last.headers["content-length"] == "8"


def test_binary_body_is_forwarded_intact(mocked_gateway: TestClient, recorder) -> None:
    payload = bytes(range(256)) * 100
    mocked_gateway.put("/api/products/1", content=payload)
    assert recorder.last.content == payload


def test_end_to_end_headers_are_forwarded(mocked_gateway: TestClient, recorder) -> None:
    mocked_gateway.get("/api/users", headers={"X-Custom": "1", "Accept": "text/csv", "Cookie": "a=1"})

    headers = recorder.last.headers
    assert headers["cookie"] == "a=1"
    assert headers["x-custom"] == "1"
    assert headers["accept"] == "text/csv"


def test_hop_by_hop_headers_are_stripped(mocked_gateway: TestClient, recorder) -> None:
    mocked_gateway.get(
        "/api/users",
        headers={
            "Connection": "keep-alive, X-Secret-Hop",
            "X-Secret-Hop": "only for the first hop",
            "Keep-Alive": "timeout=5",
            "TE": "trailers",
            "Proxy-Authorization": "Basic Zm9vOmJhcg==",
            "Upgrade": "websocket",
        },
    )
    forwarded = {name.lower() for name in recorder.last.headers}
    assert not forwarded & {"x-secret-hop", "keep-alive", "te", "proxy-authorization", "upgrade"}


def test_host_is_the_upstream_and_original_travels_in_forwarded_headers(mocked_gateway: TestClient, recorder) -> None:
    mocked_gateway.get("/api/users", headers={"Host": "api.example.com"})

    headers = recorder.last.headers
    assert headers["host"] == "127.0.0.1:8001"
    assert headers["x-forwarded-host"] == "api.example.com"
    assert headers["x-forwarded-proto"] == "http"
    assert headers["x-forwarded-prefix"] == "/api/users"
    assert headers["x-forwarded-for"] == "testclient"


def test_x_forwarded_for_is_appended_not_replaced(mocked_gateway: TestClient, recorder) -> None:
    mocked_gateway.get("/api/users", headers={"X-Forwarded-For": "203.0.113.7, 10.0.0.1"})
    assert recorder.last.headers["x-forwarded-for"] == "203.0.113.7, 10.0.0.1, testclient"


def test_client_cannot_spoof_forwarded_prefix(mocked_gateway: TestClient, recorder) -> None:
    mocked_gateway.get("/api/users", headers={"X-Forwarded-Prefix": "/admin", "X-Forwarded-Host": "evil"})
    assert recorder.last.headers.get_list("x-forwarded-prefix") == ["/api/users"]
    assert recorder.last.headers.get_list("x-forwarded-host") == ["testserver"]


def test_unsafe_paths_are_rejected_before_forwarding(mocked_gateway: TestClient, recorder) -> None:
    for path in ["/api/users/%2e%2e/%2e%2e/admin", "/api/users/..%2Fsecret", "/api/users/a%5Cb", "/api/users/%00"]:
        response = mocked_gateway.get(path)
        assert response.status_code == 400, path
        assert response.json()["error"]["message"] == "Path contains illegal segments"
    assert recorder.requests == []


# --- What comes back ---------------------------------------------------------


def test_upstream_status_headers_and_body_are_relayed(make_gateway, make_recorder) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            418,
            headers=[("X-Upstream", "yes"), ("Set-Cookie", "a=1"), ("Set-Cookie", "b=2"), ("Connection", "close")],
            content=b"short and stout",
        )

    client = make_gateway(make_recorder(handler))
    response = client.get("/api/users")

    assert response.status_code == 418
    assert response.content == b"short and stout"
    assert response.headers["x-upstream"] == "yes"
    assert response.headers.get_list("set-cookie") == ["a=1", "b=2"]  # duplicates preserved


def test_upstream_errors_are_passed_through_unchanged(make_gateway, make_recorder) -> None:
    body = {"error": {"status_code": 500, "message": "boom", "details": None}}
    client = make_gateway(make_recorder(lambda r: httpx.Response(500, json=body)))

    response = client.get("/api/users")

    assert response.status_code == 500
    assert response.json() == body


def test_compressed_body_is_relayed_without_recompression(make_gateway, make_recorder) -> None:
    import gzip

    compressed = gzip.compress(b"x" * 10_000)
    headers = {"Content-Encoding": "gzip", "Content-Length": str(len(compressed))}
    handler = lambda r: httpx.Response(200, headers=headers, stream=TrackingStream([compressed]))  # noqa: E731
    client = make_gateway(make_recorder(handler))

    with client.stream("GET", "/api/users", headers={"Accept-Encoding": "gzip"}) as response:
        raw = b"".join(response.iter_raw())

    assert response.headers["content-encoding"] == "gzip"
    assert response.headers["content-length"] == str(len(compressed))
    assert raw == compressed  # byte-for-byte: not decompressed, not recompressed
    assert gzip.decompress(raw) == b"x" * 10_000


def test_large_response_is_streamed_in_chunks(make_gateway, make_recorder) -> None:
    chunks = [b"a" * 65_536 for _ in range(32)]  # 2 MiB

    class ChunkedStream(httpx.AsyncByteStream):
        async def __aiter__(self):
            for chunk in chunks:
                yield chunk

    client = make_gateway(make_recorder(lambda r: httpx.Response(200, stream=ChunkedStream())))

    with client.stream("GET", "/api/products") as response:
        received = list(response.iter_raw())

    assert b"".join(received) == b"".join(chunks)


class TrackingStream(httpx.AsyncByteStream):
    def __init__(self, chunks: list[bytes], fail_after: int | None = None) -> None:
        self.chunks, self.fail_after, self.closed = chunks, fail_after, False

    async def __aiter__(self):
        for index, chunk in enumerate(self.chunks):
            if index == self.fail_after:
                raise httpx.ReadError("upstream died")
            yield chunk

    async def aclose(self) -> None:
        self.closed = True


def test_upstream_connection_is_released_after_response(make_gateway, make_recorder) -> None:
    stream = TrackingStream([b"hello"])
    client = make_gateway(make_recorder(lambda r: httpx.Response(200, stream=stream)))

    assert client.get("/api/users").content == b"hello"
    assert stream.closed


def test_upstream_failure_mid_stream_aborts_and_releases_connection(make_gateway, make_recorder) -> None:
    stream = TrackingStream([b"part-1", b"part-2"], fail_after=1)
    client = make_gateway(make_recorder(lambda r: httpx.Response(200, stream=stream)), raise_server_exceptions=False)

    response = client.get("/api/users")

    # Status 200 was already sent, so the gateway cannot turn this into a 502;
    # it aborts the stream instead. (Over a real socket the connection is cut
    # and the client sees a protocol error; TestClient just ends the body.)
    assert response.status_code == 200
    assert response.content == b"part-1"
    assert stream.closed


# --- Failure handling ---------------------------------------------------------


@pytest.mark.parametrize(
    ("exception", "status", "message"),
    [
        (httpx.ConnectError("refused"), 502, "Service 'user-service' is unavailable"),
        (httpx.ConnectTimeout("slow connect"), 504, "Service 'user-service' did not respond in time"),
        (httpx.ReadTimeout("slow read"), 504, "Service 'user-service' did not respond in time"),
        (httpx.PoolTimeout("pool full"), 503, "Gateway is at capacity for service 'user-service'"),
        (httpx.RemoteProtocolError("garbage"), 502, "Service 'user-service' returned an invalid response"),
        (httpx.ReadError("reset"), 502, "Service 'user-service' returned an invalid response"),
    ],
)
def test_transport_failures_map_to_gateway_errors(make_gateway, make_recorder, exception, status, message) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise exception

    client = make_gateway(make_recorder(handler))
    response = client.get("/api/users/1?token=secret")

    assert response.status_code == status
    assert response.json() == {"error": {"status_code": status, "message": message, "details": None}}
    assert "127.0.0.1" not in response.text  # internal addresses are not exposed


def test_default_timeouts_are_applied(mocked_gateway: TestClient, recorder) -> None:
    mocked_gateway.get("/api/users")
    assert recorder.last.extensions["timeout"] == {"connect": 3.0, "read": 10.0, "write": 10.0, "pool": 3.0}


def test_per_route_timeout_overrides_default(make_gateway, make_recorder) -> None:
    recorder = make_recorder()
    slow = ServiceRoute(name="reports", prefix="/api/reports", upstream_url="http://reports:9000", timeout_seconds=60)
    client = make_gateway(recorder, services=[slow])

    client.get("/api/reports/annual")

    assert recorder.last.extensions["timeout"] == {"connect": 3.0, "read": 60.0, "write": 60.0, "pool": 3.0}


def test_connect_timeout_never_exceeds_route_timeout(make_gateway, make_recorder) -> None:
    recorder = make_recorder()
    fast = ServiceRoute(name="fast", prefix="/api/fast", upstream_url="http://fast:9000", timeout_seconds=0.5)
    make_gateway(recorder, services=[fast]).get("/api/fast")
    assert recorder.last.extensions["timeout"]["connect"] == 0.5


# --- Location rewriting --------------------------------------------------------

MATCH = RouteMatch(
    route=ServiceRoute(name="users", prefix="/api/users", upstream_url="http://127.0.0.1:8001/users"), remainder=""
)


@pytest.mark.parametrize(
    ("location", "expected"),
    [
        ("http://127.0.0.1:8001/users", "https://gw.example.com/api/users"),
        ("http://127.0.0.1:8001/users/7?x=1", "https://gw.example.com/api/users/7?x=1"),
        ("/users/7", "https://gw.example.com/api/users/7"),
        ("/users", "https://gw.example.com/api/users"),
        ("http://127.0.0.1:8001/usersx", "http://127.0.0.1:8001/usersx"),  # not within the route
        ("/other", "/other"),
        ("https://elsewhere.com/x", "https://elsewhere.com/x"),
        ("//evil.com/users", "//evil.com/users"),
        ("relative/path", "relative/path"),
    ],
)
def test_rewrite_location(location: str, expected: str) -> None:
    assert rewrite_location(location, MATCH, "https://gw.example.com/") == expected


def test_location_rewrite_for_root_upstream() -> None:
    match = RouteMatch(route=ServiceRoute(name="s", prefix="/svc", upstream_url="http://s:9000"), remainder="")
    assert rewrite_location("/health", match, "http://gw/") == "http://gw/svc/health"
    assert rewrite_location("http://s:9000/x", match, "http://gw/") == "http://gw/svc/x"


# --- Lifecycle -----------------------------------------------------------------


def test_proxy_is_unavailable_before_startup(recorder) -> None:
    from gateway.config import GatewaySettings
    from gateway.main import build_app

    app = build_app(GatewaySettings(_env_file=None), upstream_transport=recorder)
    client = TestClient(app)  # no "with": lifespan never runs

    response = client.get("/api/users")

    assert response.status_code == 503
    assert response.json()["error"]["message"] == "Gateway is not ready"
    assert recorder.requests == []


def test_tls_context_is_built_once_per_process() -> None:
    from gateway.routing.proxy import shared_ssl_context

    assert shared_ssl_context() is shared_ssl_context()
