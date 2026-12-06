"""Unit tests for the auth building blocks: passwords, API keys, tokens, roles, policy."""

import threading
from datetime import timedelta
from uuid import uuid4

import jwt
import pytest
from pwdlib.hashers.argon2 import Argon2Hasher

from gateway.auth.api_keys import generate_api_key, hash_secret, parse_api_key, secret_matches
from gateway.auth.errors import MissingCredentialsError, PermissionDeniedError
from gateway.auth.models import Principal, Role, UserRecord, expand_roles, utc_now
from gateway.auth.passwords import PasswordService
from gateway.auth.policy import authorize_route
from gateway.auth.tokens import InvalidTokenError, TokenService
from gateway.routing.models import ServiceRoute

FAST = Argon2Hasher(time_cost=1, memory_cost=1024, parallelism=1)
SECRET = "k" * 64  # long enough for every HS* variant (RFC 7518 3.2)

# --- Passwords ---------------------------------------------------------------------


async def test_password_hash_round_trip() -> None:
    service = PasswordService(FAST)
    hashed = await service.hash("correct horse battery staple")

    assert hashed.startswith("$argon2id$")
    assert "correct horse" not in hashed
    assert await service.verify("correct horse battery staple", hashed)
    assert not await service.verify("wrong password", hashed)


async def test_same_password_hashes_differently_each_time() -> None:
    service = PasswordService(FAST)
    assert await service.hash("same password!!") != await service.hash("same password!!")  # random salt


async def test_unknown_user_and_garbage_hash_never_verify() -> None:
    service = PasswordService(FAST)
    assert not await service.verify("anything", None)  # dummy hash path
    assert not await service.verify("anything", "not-a-real-hash")


async def test_hashing_runs_off_the_event_loop_thread() -> None:
    loop_thread = threading.get_ident()
    seen: list[int] = []

    class SpyHasher(Argon2Hasher):
        def hash(self, password, *, salt=None):  # noqa: ANN001, ANN201
            seen.append(threading.get_ident())
            return super().hash(password, salt=salt)

    service = PasswordService(SpyHasher(time_cost=1, memory_cost=1024, parallelism=1))
    seen.clear()  # ignore the dummy hash computed in __init__
    await service.hash("some long password")

    assert seen and seen[0] != loop_thread


# --- API keys ----------------------------------------------------------------------


def test_generated_key_format_and_hash() -> None:
    key = generate_api_key()

    assert key.plaintext.startswith(f"qk_{key.key_id}_")
    assert len(key.key_id) == 12
    key_id, secret = parse_api_key(key.plaintext)
    assert key_id == key.key_id
    assert secret_matches(secret, key.secret_hash)
    assert key.secret_hash == hash_secret(secret)
    assert secret not in key.secret_hash


def test_keys_are_unique() -> None:
    assert len({generate_api_key().plaintext for _ in range(200)}) == 200


def test_secret_containing_underscores_parses() -> None:
    assert parse_api_key("qk_0123456789ab_a_b_c-d") == ("0123456789ab", "a_b_c-d")


@pytest.mark.parametrize(
    "value",
    [
        "",
        "qk_",
        "sk_0123456789ab_secret",
        "qk_0123456789ab",
        "qk_0123456789ab_",
        "qk_0123456789abXsecret",
        "qk_ZZZZZZZZZZZZ_secret",
        "qk_0123456789ab_" + "s" * 200,
    ],
)
def test_malformed_keys_are_rejected(value: str) -> None:
    assert parse_api_key(value) is None


def test_wrong_secret_does_not_match() -> None:
    key = generate_api_key()
    assert not secret_matches("guess", key.secret_hash)


# --- Tokens --------------------------------------------------------------------------


def _tokens(**overrides) -> TokenService:
    params = {"algorithm": "HS256", "issuer": "qk", "audience": "qk-api", "ttl": timedelta(minutes=15)} | overrides
    return TokenService(overrides.pop("secret", SECRET), **{k: v for k, v in params.items() if k != "secret"})


def _user(**overrides) -> UserRecord:
    fields = {
        "id": uuid4(), "username": "alice", "password_hash": "x",
        "roles": frozenset({Role.USER}), "created_at": utc_now(),
    }
    return UserRecord(**(fields | overrides))


def test_token_round_trip_has_expected_claims() -> None:
    user = _user()
    issued = _tokens().issue(user)
    claims = _tokens().verify(issued.access_token)

    assert claims["sub"] == str(user.id)
    assert claims["name"] == "alice"
    assert claims["roles"] == ["user"]
    assert claims["iss"] == "qk" and claims["aud"] == "qk-api" and claims["typ"] == "access"
    assert claims["jti"] == issued.token_id
    assert claims["exp"] - claims["iat"] == 900
    assert issued.expires_in == 900


def test_expired_token_is_rejected() -> None:
    expired = _tokens(ttl=timedelta(seconds=-30)).issue(_user()).access_token
    with pytest.raises(InvalidTokenError, match="ExpiredSignature"):
        _tokens().verify(expired)


def test_token_signed_with_another_key_is_rejected() -> None:
    forged = TokenService("z" * 64, algorithm="HS256", issuer="qk", audience="qk-api", ttl=timedelta(minutes=5))
    with pytest.raises(InvalidTokenError):
        _tokens().verify(forged.issue(_user()).access_token)


@pytest.mark.parametrize(("field", "value"), [("issuer", "someone-else"), ("audience", "other-api")])
def test_token_for_another_issuer_or_audience_is_rejected(field: str, value: str) -> None:
    token = _tokens(**{field: value}).issue(_user()).access_token
    with pytest.raises(InvalidTokenError):
        _tokens().verify(token)


def test_alg_none_token_is_rejected() -> None:
    now = utc_now()
    claims = {"sub": str(uuid4()), "iss": "qk", "aud": "qk-api", "typ": "access", "jti": "x",
              "iat": now, "nbf": now, "exp": now + timedelta(minutes=5)}
    unsigned = jwt.encode(claims, key=None, algorithm="none")
    with pytest.raises(InvalidTokenError):
        _tokens().verify(unsigned)


def test_algorithm_is_pinned() -> None:
    other_alg = _tokens(algorithm="HS512").issue(_user()).access_token
    with pytest.raises(InvalidTokenError):
        _tokens(algorithm="HS256").verify(other_alg)


def test_tampered_payload_is_rejected() -> None:
    header, payload, signature = _tokens().issue(_user()).access_token.split(".")
    import base64
    import json

    claims = json.loads(base64.urlsafe_b64decode(payload + "=="))
    claims["roles"] = ["admin"]
    forged_payload = base64.urlsafe_b64encode(json.dumps(claims).encode()).rstrip(b"=").decode()
    with pytest.raises(InvalidTokenError):
        _tokens().verify(f"{header}.{forged_payload}.{signature}")


@pytest.mark.parametrize("missing", ["exp", "jti", "typ", "sub"])
def test_required_claims(missing: str) -> None:
    now = utc_now()
    claims = {"sub": str(uuid4()), "iss": "qk", "aud": "qk-api", "typ": "access", "jti": "x",
              "iat": now, "nbf": now, "exp": now + timedelta(minutes=5)}
    del claims[missing]
    with pytest.raises(InvalidTokenError):
        _tokens().verify(jwt.encode(claims, SECRET, algorithm="HS256"))


def test_wrong_token_type_is_rejected() -> None:
    now = utc_now()
    claims = {"sub": str(uuid4()), "iss": "qk", "aud": "qk-api", "typ": "refresh", "jti": "x",
              "iat": now, "nbf": now, "exp": now + timedelta(minutes=5)}
    with pytest.raises(InvalidTokenError, match="type"):
        _tokens().verify(jwt.encode(claims, SECRET, algorithm="HS256"))


@pytest.mark.parametrize("garbage", ["", "abc", "a.b.c", "Bearer x"])
def test_garbage_tokens_are_rejected(garbage: str) -> None:
    with pytest.raises(InvalidTokenError):
        _tokens().verify(garbage)


# --- Roles and route policy ----------------------------------------------------------


def test_admin_implies_user() -> None:
    assert expand_roles(frozenset({Role.ADMIN})) == {Role.ADMIN, Role.USER}
    assert expand_roles(frozenset({Role.USER})) == {Role.USER}
    assert expand_roles(frozenset()) == frozenset()


def _principal(*roles: Role) -> Principal:
    return Principal(user_id=uuid4(), username="p", roles=expand_roles(frozenset(roles)), auth_method="jwt")


ROUTE = ServiceRoute(name="r", prefix="/r", upstream_url="http://r")
PUBLIC = ROUTE.model_copy(update={"public": True})
ADMIN_ONLY = ROUTE.model_copy(update={"roles": (Role.ADMIN,)})
ADMIN_WRITES = ROUTE.model_copy(update={"write_roles": (Role.ADMIN,)})


def test_public_route_allows_anyone() -> None:
    authorize_route(None, PUBLIC, "POST")


def test_private_route_requires_authentication() -> None:
    with pytest.raises(MissingCredentialsError):
        authorize_route(None, ROUTE, "GET")
    authorize_route(_principal(Role.USER), ROUTE, "DELETE")


def test_roles_apply_to_every_method() -> None:
    with pytest.raises(PermissionDeniedError):
        authorize_route(_principal(Role.USER), ADMIN_ONLY, "GET")
    authorize_route(_principal(Role.ADMIN), ADMIN_ONLY, "GET")


@pytest.mark.parametrize("method", ["GET", "HEAD", "OPTIONS", "get"])
def test_write_roles_do_not_affect_safe_methods(method: str) -> None:
    authorize_route(_principal(Role.USER), ADMIN_WRITES, method)


@pytest.mark.parametrize("method", ["POST", "PUT", "PATCH", "DELETE", "post"])
def test_write_roles_apply_to_unsafe_methods(method: str) -> None:
    with pytest.raises(PermissionDeniedError):
        authorize_route(_principal(Role.USER), ADMIN_WRITES, method)
    authorize_route(_principal(Role.ADMIN), ADMIN_WRITES, method)


def test_public_route_cannot_declare_roles() -> None:
    from pydantic import ValidationError

    with pytest.raises(ValidationError, match="public"):
        ServiceRoute(name="r", prefix="/r", upstream_url="http://r", public=True, roles=("admin",))
