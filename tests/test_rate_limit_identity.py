from uuid import uuid4

import pytest
from starlette.requests import Request

from gateway.auth.models import Principal, Role
from gateway.rate_limiting.identity import account_key, client_ip, identity_key, ip_bucket


def make_request(peer: str = "10.0.0.2", forwarded: list[str] | None = None) -> Request:
    headers = [(b"x-forwarded-for", value.encode()) for value in forwarded or []]
    return Request({"type": "http", "headers": headers, "client": (peer, 5000)})


def test_without_trusted_proxies_the_peer_is_the_client() -> None:
    request = make_request(forwarded=["6.6.6.6"])  # spoofed by the client
    assert client_ip(request, trusted_hops=0) == "10.0.0.2"


def test_one_trusted_proxy_uses_the_address_it_appended() -> None:
    request = make_request(forwarded=["6.6.6.6, 203.0.113.9"])  # client sent 6.6.6.6, our LB appended .9
    assert client_ip(request, trusted_hops=1) == "203.0.113.9"


def test_two_trusted_proxies() -> None:
    request = make_request(forwarded=["6.6.6.6, 203.0.113.9, 10.0.0.7"])
    assert client_ip(request, trusted_hops=2) == "203.0.113.9"


def test_multiple_forwarded_headers_are_one_chain() -> None:
    request = make_request(forwarded=["6.6.6.6", "203.0.113.9"])
    assert client_ip(request, trusted_hops=1) == "203.0.113.9"


def test_short_chain_takes_the_leftmost() -> None:
    assert client_ip(make_request(forwarded=[]), trusted_hops=2) == "10.0.0.2"
    assert client_ip(make_request(forwarded=["203.0.113.9"]), trusted_hops=3) == "203.0.113.9"


def test_garbage_forwarded_value_falls_back_to_peer() -> None:
    assert client_ip(make_request(forwarded=["not-an-ip"]), trusted_hops=1) == "10.0.0.2"


@pytest.mark.parametrize(
    ("ip", "bucket"),
    [
        ("203.0.113.9", "203.0.113.9"),
        ("2001:db8:1:2:3:4:5:6", "2001:db8:1:2::/64"),
        ("2001:db8:1:2:ffff::1", "2001:db8:1:2::/64"),  # same /64, same bucket
        ("::ffff:203.0.113.9", "203.0.113.9"),  # IPv4-mapped IPv6
        ("testclient", "testclient"),
    ],
)
def test_ip_buckets(ip: str, bucket: str) -> None:
    assert ip_bucket(ip) == bucket


def _principal(method: str, key_id: str | None = None) -> Principal:
    return Principal(user_id=uuid4(), username="u", roles=frozenset({Role.USER}), auth_method=method, api_key_id=key_id)


def test_identity_tiers() -> None:
    jwt_user = _principal("jwt")
    key_user = _principal("api_key", "0123456789ab")

    assert identity_key(None, "203.0.113.9") == ("anonymous", "ip:203.0.113.9")
    assert identity_key(jwt_user, "1.2.3.4") == ("user", f"user:{jwt_user.user_id}")
    assert identity_key(key_user, "1.2.3.4") == ("api_key", "key:0123456789ab")


def test_account_keys_are_normalised_and_opaque() -> None:
    assert account_key("Alice") == account_key("  alice ")
    assert len(account_key("x" * 500)) == 32
    assert "alice" not in account_key("alice")
    assert account_key("a\r\nb") .isalnum()
