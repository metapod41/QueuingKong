"""Rate limiting enforced end to end through the gateway (fakeredis)."""

import fakeredis
import pytest
from fastapi.testclient import TestClient

from conftest import ADMIN_PASSWORD, ADMIN_USERNAME, build_test_gateway, fake_redis, login
from gateway.routing.models import ServiceRoute

STATUS = ServiceRoute(name="status", prefix="/api/status", upstream_url="http://status:9000", public=True)


@pytest.fixture
def limited(make_gateway, recorder):
    """Factory for a gateway with tight limits and a recording upstream."""

    def factory(**overrides) -> TestClient:
        settings = {"rate_limit_user": "3/minute", "rate_limit_anonymous": "2/minute"} | overrides
        return make_gateway(recorder, as_admin=False, **settings)

    return factory


def user_token(client: TestClient, name: str = "alice") -> dict[str, str]:
    client.post("/auth/register", json={"username": name, "password": "wonderland-key-01"})
    return login(client, name, "wonderland-key-01")


# --- Proxied traffic ---------------------------------------------------------------------


def test_user_limit_with_headers_and_429(limited, recorder) -> None:
    client = limited()
    headers = user_token(client)

    responses = [client.get("/api/users", headers=headers) for _ in range(4)]

    assert [r.status_code for r in responses] == [200, 200, 200, 429]
    assert [r.headers["x-ratelimit-remaining"] for r in responses] == ["2", "1", "0", "0"]
    assert all(r.headers["x-ratelimit-limit"] == "3" for r in responses)
    assert all(0 < int(r.headers["x-ratelimit-reset"]) <= 60 for r in responses)

    blocked = responses[-1]
    assert 1 <= int(blocked.headers["retry-after"]) <= 60
    assert blocked.json()["error"]["status_code"] == 429
    assert blocked.json()["error"]["message"].startswith("Rate limit exceeded. Try again in ")
    assert len(recorder.requests) == 3  # the 429 never reached the upstream


def test_users_have_independent_budgets(limited) -> None:
    client = limited()
    alice, bob = user_token(client, "alice"), user_token(client, "bobby")

    assert [client.get("/api/users", headers=alice).status_code for _ in range(4)][-1] == 429
    assert client.get("/api/users", headers=bob).status_code == 200


def test_api_key_has_its_own_budget(limited) -> None:
    client = limited(rate_limit_api_key="2/minute")
    token = user_token(client)
    key = client.post("/auth/api-keys", json={"name": "ci"}, headers=token).json()["api_key"]

    assert [client.get("/api/users", headers={"X-API-Key": key}).status_code for _ in range(3)] == [200, 200, 429]
    assert client.get("/api/users", headers=token).status_code == 200  # the user's own budget is untouched


def test_anonymous_requests_are_limited_per_ip(make_gateway, recorder) -> None:
    client = make_gateway(recorder, as_admin=False, services=[STATUS], rate_limit_anonymous="2/minute")
    assert [client.get("/api/status").status_code for _ in range(3)] == [200, 200, 429]


def test_forbidden_attempts_still_use_quota(limited) -> None:
    client = limited()
    headers = user_token(client)
    # POST /api/products needs admin: 403, but it still counts.
    assert [client.post("/api/products", json={}, headers=headers).status_code for _ in range(4)] == [403, 403, 403, 429]


def test_invalid_credentials_are_rejected_before_counting(limited) -> None:
    client = limited()
    for _ in range(5):
        assert client.get("/api/users", headers={"Authorization": "Bearer forged"}).status_code == 401


def test_health_is_never_rate_limited(limited) -> None:
    client = limited(rate_limit_anonymous="1/minute")
    assert all(client.get("/health").status_code == 200 for _ in range(10))
    assert "x-ratelimit-limit" not in client.get("/health").headers


# --- Gateway endpoints -----------------------------------------------------------------------


def test_gateway_endpoints_share_the_identity_budget(limited) -> None:
    client = limited()
    headers = user_token(client)

    me = client.get("/auth/me", headers=headers)
    assert me.headers["x-ratelimit-remaining"] == "2"
    client.get("/api/users", headers=headers)
    client.get("/auth/api-keys", headers=headers)
    assert client.get("/auth/me", headers=headers).status_code == 429


def test_admin_endpoints_are_limited(make_gateway) -> None:
    client = make_gateway(rate_limit_user="2/minute")  # logged in as admin
    assert [client.get("/admin/services").status_code for _ in range(3)] == [200, 200, 429]


# --- Brute-force protection ----------------------------------------------------------------------


def test_login_attempts_per_account_are_limited(make_gateway) -> None:
    client = make_gateway(as_admin=False, rate_limit_login_account="3/minute")
    wrong = {"username": ADMIN_USERNAME, "password": "guess-password-1"}

    assert [client.post("/auth/token", json=wrong).status_code for _ in range(3)] == [401, 401, 401]
    # Even the correct password is now refused: the account is protected, not the attempt.
    blocked = client.post("/auth/token", json={"username": ADMIN_USERNAME, "password": ADMIN_PASSWORD})
    assert blocked.status_code == 429
    assert "retry-after" in blocked.headers


def test_login_account_limit_ignores_username_case(make_gateway) -> None:
    client = make_gateway(as_admin=False, rate_limit_login_account="2/minute")
    for name in ["admin", "ADMIN"]:
        client.post("/auth/token", json={"username": name, "password": "guess-password-1"})
    assert client.post("/auth/token", json={"username": "Admin", "password": "x"}).status_code == 429


def test_login_attempts_per_ip_are_limited_across_accounts(make_gateway) -> None:
    client = make_gateway(as_admin=False, rate_limit_login_ip="3/minute")
    statuses = [
        client.post("/auth/token", json={"username": f"victim{i}", "password": "guess-password-1"}).status_code
        for i in range(4)
    ]
    assert statuses == [401, 401, 401, 429]  # credential stuffing from one address


def test_blocked_logins_skip_the_password_hash(make_gateway) -> None:
    client = make_gateway(as_admin=False, rate_limit_login_account="1/minute")
    auth = client.app.state.auth
    calls = []
    original = auth.passwords.verify

    async def counting_verify(*args):
        calls.append(1)
        return await original(*args)

    auth.passwords.verify = counting_verify
    for _ in range(5):
        client.post("/auth/token", json={"username": "admin", "password": "guess-password-1"})
    assert len(calls) == 1  # the four 429s cost no Argon2 work


def test_registration_is_limited_per_ip(make_gateway) -> None:
    client = make_gateway(as_admin=False, rate_limit_register_ip="2/hour")
    codes = [
        client.post("/auth/register", json={"username": f"user{i}", "password": "long-enough-pass-1"}).status_code
        for i in range(3)
    ]
    assert codes == [201, 201, 429]


# --- Distributed behaviour -----------------------------------------------------------------------


def test_limits_are_shared_across_gateway_instances(recorder) -> None:
    """Two gateways, one Redis: the budget is global, not per instance."""
    server = fakeredis.FakeServer()
    overrides = {"rate_limit_anonymous": "4/minute", "services": [STATUS]}
    gateway_a = build_test_gateway(recorder, redis_client=fakeredis.FakeAsyncRedis(server=server), **overrides)
    gateway_b = build_test_gateway(recorder, redis_client=fakeredis.FakeAsyncRedis(server=server), **overrides)

    with TestClient(gateway_a) as a, TestClient(gateway_b) as b:
        statuses = [(a if i % 2 else b).get("/api/status").status_code for i in range(6)]

    assert statuses == [200, 200, 200, 200, 429, 429]


@pytest.mark.parametrize("algorithm", ["fixed_window", "sliding_window", "token_bucket"])
def test_every_algorithm_works_through_the_gateway(make_gateway, recorder, algorithm: str) -> None:
    client = make_gateway(
        recorder, as_admin=False, services=[STATUS], rate_limit_algorithm=algorithm, rate_limit_anonymous="3/minute"
    )
    assert [client.get("/api/status").status_code for _ in range(4)] == [200, 200, 200, 429]


# --- Client identity behind proxies ------------------------------------------------------------


def test_spoofed_forwarded_for_does_not_evade_ip_limits(make_gateway, recorder) -> None:
    client = make_gateway(recorder, as_admin=False, services=[STATUS], rate_limit_anonymous="2/minute")
    codes = [client.get("/api/status", headers={"X-Forwarded-For": f"6.6.6.{i}"}).status_code for i in range(3)]
    assert codes == [200, 200, 429]


def test_trusted_proxy_hops_separate_real_clients(make_gateway, recorder) -> None:
    client = make_gateway(
        recorder, as_admin=False, services=[STATUS], rate_limit_anonymous="1/minute", trusted_proxy_hops=1
    )
    # Our (trusted) load balancer appends each real client's address.
    assert client.get("/api/status", headers={"X-Forwarded-For": "203.0.113.1"}).status_code == 200
    assert client.get("/api/status", headers={"X-Forwarded-For": "203.0.113.2"}).status_code == 200
    assert client.get("/api/status", headers={"X-Forwarded-For": "203.0.113.1"}).status_code == 429


# --- Redis failures -----------------------------------------------------------------------------------


def _gateway_with_broken_redis(recorder, **overrides) -> tuple[TestClient, fakeredis.FakeServer]:
    server = fakeredis.FakeServer()
    app = build_test_gateway(
        recorder, redis_client=fakeredis.FakeAsyncRedis(server=server), services=[STATUS], **overrides
    )
    return TestClient(app), server


def test_fail_open_allows_traffic_when_redis_is_down(recorder) -> None:
    clock = _Clock()
    client, server = _gateway_with_broken_redis(recorder, rate_limit_anonymous="1/minute", clock=clock)
    with client:
        server.connected = False  # simulate Redis going away
        responses = [client.get("/api/status") for _ in range(5)]
        assert all(r.status_code == 200 for r in responses)
        assert "x-ratelimit-limit" not in responses[0].headers
        assert client.get("/health/ready").status_code == 200  # still in rotation

        server.connected = True  # Redis is back, but its circuit breaker is still open...
        assert client.get("/api/status").status_code == 200
        assert "x-ratelimit-limit" not in client.get("/api/status").headers

        clock.advance(6)  # ...until the recovery period passes; then a probe closes it
        assert [client.get("/api/status").status_code for _ in range(2)] == [200, 429]


class _Clock:
    def __init__(self) -> None:
        self.now = 1_000_000.0

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


def test_fail_closed_rejects_traffic_when_redis_is_down(recorder) -> None:
    client, server = _gateway_with_broken_redis(recorder, rate_limit_fail_open=False)
    with client:
        assert client.get("/health/ready").json()["checks"] == {"redis": True}
        server.connected = False
        response = client.get("/api/status")
        assert response.status_code == 503
        assert response.headers["retry-after"] == "5"
        assert client.get("/health/ready").status_code == 503
        assert client.get("/health").status_code == 200  # alive, just not ready


def test_disabled_rate_limiting_adds_nothing(make_gateway, recorder) -> None:
    client = make_gateway(recorder, as_admin=False, services=[STATUS], rate_limit_enabled=False,
                          rate_limit_anonymous="1/minute")
    responses = [client.get("/api/status") for _ in range(5)]
    assert all(r.status_code == 200 for r in responses)
    assert "x-ratelimit-limit" not in responses[0].headers


def test_fake_redis_helper_is_isolated() -> None:
    assert fake_redis().connection_pool.connection_kwargs["server"] is not fake_redis().connection_pool.connection_kwargs["server"]
