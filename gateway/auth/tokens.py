"""JWT access tokens (RFC 7519), signed with HMAC-SHA256.

A token is a signed, self-contained statement: "subject X was authenticated
at time T and this holds until time E". The gateway issues and verifies its
own tokens, so a shared-secret (HMAC) algorithm is enough. If other services
had to verify tokens without being able to mint them, an asymmetric algorithm
(RS256/EdDSA) with a published public key would be needed instead.

Hardening applied when decoding:

* ``algorithms`` is pinned to the configured one. Accepting whatever the
  token header says enables the classic ``alg: none`` and algorithm-confusion
  attacks.
* ``iss`` and ``aud`` must match, so a token minted for another system with
  the same key is rejected.
* ``exp``, ``iat``, ``sub``, ``jti`` and ``typ`` are required, not optional.
"""

from datetime import timedelta
from uuid import uuid4

import jwt

from gateway.auth.models import IssuedToken, UserRecord, utc_now

TOKEN_TYPE = "access"
CLOCK_SKEW_LEEWAY = timedelta(seconds=5)  # tolerate small clock drift between gateway instances


class InvalidTokenError(Exception):
    """The token is malformed, forged, expired, or not meant for us."""


class TokenService:
    def __init__(self, secret: str, *, algorithm: str, issuer: str, audience: str, ttl: timedelta) -> None:
        self._secret = secret
        self._algorithm = algorithm
        self._issuer = issuer
        self._audience = audience
        self._ttl = ttl

    def issue(self, user: UserRecord) -> IssuedToken:
        now = utc_now()
        token_id = uuid4().hex
        claims = {
            "sub": str(user.id),
            "name": user.username,
            # Informational: authorisation uses the user's *current* roles,
            # looked up on every request, so a demotion applies immediately.
            "roles": sorted(user.roles),
            "typ": TOKEN_TYPE,
            "iss": self._issuer,
            "aud": self._audience,
            "iat": now,
            "nbf": now,
            "exp": now + self._ttl,
            "jti": token_id,
        }
        token = jwt.encode(claims, self._secret, algorithm=self._algorithm)
        return IssuedToken(access_token=token, expires_in=int(self._ttl.total_seconds()), token_id=token_id)

    def verify(self, token: str) -> dict:
        try:
            claims = jwt.decode(
                token,
                self._secret,
                algorithms=[self._algorithm],
                audience=self._audience,
                issuer=self._issuer,
                leeway=CLOCK_SKEW_LEEWAY,
                options={"require": ["exp", "iat", "nbf", "sub", "iss", "aud", "jti", "typ"]},
            )
        except jwt.PyJWTError as exc:
            raise InvalidTokenError(type(exc).__name__) from exc
        if claims.get("typ") != TOKEN_TYPE:
            raise InvalidTokenError("wrong token type")
        return claims
