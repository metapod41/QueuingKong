"""Who a request counts against: an API key, a user, or a client IP address.

Client IP and trusted proxies
-----------------------------
Behind proxies, the TCP peer is the nearest proxy, and the real client is
somewhere in ``X-Forwarded-For``. That header is a list that *anyone* can
start: a client can send ``X-Forwarded-For: 1.2.3.4`` and every proxy appends
to it. Only the entries added by proxies we operate are trustworthy, so the
address is read from the right, skipping exactly ``trusted_hops`` proxies:

    peer = 10.0.0.2 (our load balancer), XFF = "6.6.6.6, 203.0.113.9"
    trusted_hops = 0  ->  10.0.0.2     (no proxy in front; XFF ignored)
    trusted_hops = 1  ->  203.0.113.9  (appended by our load balancer)

Trusting the *leftmost* entry instead would let attackers pick a new identity
per request and bypass IP limits entirely.

IPv6
----
One IPv6 user usually controls a whole /64 network (18 quintillion
addresses), so limiting per address would be trivial to dodge. IPv6 clients
are grouped by their /64 prefix.
"""

import hashlib
import ipaddress

from starlette.requests import Request

from gateway.auth.models import Principal

IPV6_PREFIX_LENGTH = 64


def client_ip(request: Request, trusted_hops: int) -> str:
    peer = request.client.host if request.client else "unknown"
    if trusted_hops <= 0:
        return peer

    forwarded = [
        part.strip()
        for value in request.headers.getlist("x-forwarded-for")
        for part in value.split(",")
        if part.strip()
    ]
    chain = forwarded + [peer]
    # chain[-1] is the peer (hop 1). The client is the entry added by the
    # outermost trusted proxy. With a shorter chain, take the leftmost.
    candidate = chain[-(trusted_hops + 1)] if len(chain) > trusted_hops else chain[0]
    try:
        ipaddress.ip_address(candidate)
    except ValueError:
        return peer  # garbage in a forwarded header: fall back to what we saw
    return candidate


def ip_bucket(ip: str) -> str:
    """The unit an IP limit applies to: the address (IPv4) or its /64 (IPv6)."""
    try:
        address = ipaddress.ip_address(ip)
    except ValueError:
        return ip
    if address.version == 6:
        if address.ipv4_mapped:  # ::ffff:1.2.3.4 is really an IPv4 client
            return str(address.ipv4_mapped)
        return str(ipaddress.ip_network(f"{address}/{IPV6_PREFIX_LENGTH}", strict=False))
    return str(address)


def identity_key(principal: Principal | None, ip: str) -> tuple[str, str]:
    """``(tier, identifier)`` for the request's caller."""
    if principal is None:
        return "anonymous", f"ip:{ip_bucket(ip)}"
    if principal.auth_method == "api_key" and principal.api_key_id:
        # Per key, not per user: one runaway CI job must not starve the
        # owner's interactive use or their other keys.
        return "api_key", f"key:{principal.api_key_id}"
    return "user", f"user:{principal.user_id}"


def account_key(username: str) -> str:
    """Hash usernames used in keys: fixed length, no client-controlled characters."""
    return hashlib.sha256(username.strip().lower().encode()).hexdigest()[:32]
