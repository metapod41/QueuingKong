"""Abusive-client detection: strikes, blocks, and their wiring into the gateway."""

from uuid import uuid4

import fakeredis
import pytest
from fastapi.testclient import TestClient

from conftest import ADMIN_PASSWORD, ADMIN_USERNAME, login
from gateway.abuse.detector import AbuseDetector, ClientBlocked
from gateway.routing.models import ServiceRoute

STATUS = ServiceRoute(name="status", prefix="/api/status", upstream_url="http://status:9000", public=True)


@pytest.fixture
async def detector(redis):
    prefix = f"qk:test-abuse:{uuid4().hex[:8]}"
    yield AbuseDetector(redis, prefix=prefix, threshold=3, window_seconds=60, block_seconds=120)
    async for key in redis.scan_iter(match=f"{prefix}:*"):
        await redis.delete(key)


# --- Detector (fake and real Redis) --------------------------------------------------------


async def test_threshold_strikes_block_the_subject(detector) -> None:
    assert await detector.record_strike("ip:1.2.3.4", "test") == 0
    assert await detector.record_strike("ip:1.2.3.4", "test") == 0
    await detector.ensure_allowed("ip:1.2.3.4")  # two strikes: still allowed

    assert await detector.record_strike("ip:1.2.3.4", "test") == 120  # third strike blocks

    with pytest.raises(ClientBlocked) as exc:
        await detector.ensure_allowed("ip:9.9.9.9", "ip:1.2.3.4")
    assert exc.value.subject == "ip:1.2.3.4"
    assert 119 <= exc.value.retry_after <= 120


async def test_subjects_are_independent(detector) -> None:
    for _ in range(3):
        await detector.record_strike("user:a", "test")
    await detector.ensure_allowed("user:b")


async def test_strikes_while_blocked_do_not_extend_the_block(detector) -> None:
    for _ in range(3):
        await detector.record_strike("key:k1", "test")
    remaining = await detector.record_strike("key:k1", "test")
    assert 0 < remaining <= 120  # reports the remaining block; doesn't restart it


async def test_list_and_unblock(detector) -> None:
    for subject in ("ip:2001:db8::/64", "user:x"):
        for _ in range(3):
            await detector.record_strike(subject, "test")

    blocked = await detector.list_blocked()
    assert [row["subject"] for row in blocked] == ["ip:2001:db8::/64", "user:x"]
    assert all(118 <= row["remaining_seconds"] <= 120 for row in blocked)

    assert await detector.unblock("user:x")
    await detector.ensure_allowed("user:x")
    assert not await detector.unblock("user:never")


async def test_disabled_detector_never_blocks() -> None:
    detector = AbuseDetector(fakeredis.FakeAsyncRedis(server=fakeredis.FakeServer()), prefix="qk:a", threshold=2,
                             window_seconds=60, block_seconds=60, enabled=False)
    for _ in range(5):
        await detector.record_strike("ip:x", "test")
    await detector.ensure_allowed("ip:x")


async def test_detector_fails_open() -> None:
    server = fakeredis.FakeServer()
    detector = AbuseDetector(fakeredis.FakeAsyncRedis(server=server), prefix="qk:a", threshold=2,
                             window_seconds=60, block_seconds=60)
    server.connected = False
    assert await detector.record_strike("ip:x", "test") == 0
    await detector.ensure_allowed("ip:x")


# --- Through the gateway -------------------------------------------------------------------


@pytest.fixture
def abusive(make_gateway, recorder):
    def factory(**overrides) -> TestClient:
        settings = {"abuse_strike_threshold": 3, "services": [STATUS], "rate_limit_anonymous": "2/minute"}
        return make_gateway(recorder, as_admin=False, **(settings | overrides))

    return factory


def test_repeated_rate_limit_violations_block_the_client(abusive, recorder) -> None:
    client = abusive()
    codes = [client.get("/api/status").status_code for _ in range(5)]
    assert codes == [200, 200, 429, 429, 429]  # third 429 is the third strike

    blocked = client.get("/api/status")
    assert blocked.status_code == 429
    assert blocked.json()["error"]["message"].startswith("Temporarily blocked after repeated violations")
    assert 890 <= int(blocked.headers["retry-after"]) <= 900
    assert len(recorder.requests) == 2


def test_invalid_credentials_block_the_ip_even_for_valid_credentials(abusive, recorder) -> None:
    client = abusive()
    for _ in range(3):
        assert client.get("/api/status", headers={"X-API-Key": "qk_0123456789ab_guess"}).status_code == 401

    # The IP is now blocked: even a correct login from it is refused.
    response = client.post("/auth/token", json={"username": ADMIN_USERNAME, "password": ADMIN_PASSWORD})
    assert response.status_code == 429
    assert client.get("/api/status").status_code == 429
    assert recorder.requests == []


def test_missing_credentials_are_not_strikes(abusive) -> None:
    client = abusive(services=[ServiceRoute(name="p", prefix="/api/p", upstream_url="http://p:9000")],
                     rate_limit_anonymous="100/minute")
    for _ in range(5):
        assert client.get("/api/p").status_code == 401  # anonymous on a private route
    assert client.get("/health").status_code == 200
    assert client.post("/auth/register", json={"username": "fresh", "password": "long-secret-pass-1"}).status_code == 201


def test_per_account_login_limit_does_not_block_the_victim(make_gateway) -> None:
    """An attacker hammering the admin's account must not get the admin's *identity* blocked."""
    client = make_gateway(as_admin=False, rate_limit_login_account="2/minute", abuse_strike_threshold=50)
    for _ in range(6):
        client.post("/auth/token", json={"username": ADMIN_USERNAME, "password": "wrong-guess-pass"})
    assert client.app.state.abuse is not None
    assert client.portal.call(client.app.state.abuse.list_blocked) == []


def test_admin_can_list_and_lift_blocks(abusive) -> None:
    # One trusted proxy in front: each request's client IP comes from X-Forwarded-For,
    # so the attacker and the admin can be different addresses.
    client = abusive(trusted_proxy_hops=1)
    attacker, admin_ip = {"X-Forwarded-For": "203.0.113.66"}, {"X-Forwarded-For": "198.51.100.1"}
    for _ in range(5):
        client.get("/api/status", headers=attacker)
    assert client.get("/api/status", headers=attacker).status_code == 429
    admin = login(client, ADMIN_USERNAME, ADMIN_PASSWORD, headers=admin_ip) | admin_ip

    blocks = client.get("/admin/blocks", headers=admin).json()
    assert [b["subject"] for b in blocks] == ["ip:203.0.113.66"]

    assert client.delete("/admin/blocks/ip:203.0.113.66", headers=admin).status_code == 204
    assert client.delete("/admin/blocks/ip:203.0.113.66", headers=admin).status_code == 404
    assert client.get("/admin/blocks", headers=admin).json() == []
    assert client.get("/api/status", headers=attacker).status_code in (200, 429)  # no longer *blocked*
    assert "Temporarily blocked" not in client.get("/api/status", headers=attacker).text


def test_blocks_are_admin_only(abusive) -> None:
    client = abusive()
    assert client.get("/admin/blocks").status_code == 401
