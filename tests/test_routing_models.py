import pytest
from pydantic import ValidationError

from gateway.routing.models import ServiceRoute


def route(**overrides) -> ServiceRoute:
    fields = {"name": "svc", "prefix": "/api/svc", "upstream_url": "http://127.0.0.1:9000/svc"} | overrides
    return ServiceRoute(**fields)


def test_valid_route_is_normalised() -> None:
    r = route(prefix="/api/svc/", upstream_url="http://127.0.0.1:9000/svc/")
    assert r.prefix == "/api/svc"
    assert r.upstream_url == "http://127.0.0.1:9000/svc"
    assert r.timeout_seconds is None


def test_route_is_immutable() -> None:
    with pytest.raises(ValidationError):
        route().prefix = "/other"  # type: ignore[misc]


@pytest.mark.parametrize(
    "prefix",
    ["/", "", "api", "/api//svc", "/api/../admin", "/api/./svc", "/api/s vc", "/api/%2e%2e", "/.hidden/..", "/api?x=1"],
)
def test_malformed_prefixes_are_rejected(prefix: str) -> None:
    with pytest.raises(ValidationError):
        route(prefix=prefix)


@pytest.mark.parametrize("prefix", ["/admin", "/admin/services", "/health", "/health/x", "/docs", "/openapi.json"])
def test_reserved_prefixes_are_rejected(prefix: str) -> None:
    with pytest.raises(ValidationError, match="reserved"):
        route(prefix=prefix)


def test_reserved_word_is_fine_deeper_in_the_path() -> None:
    assert route(prefix="/api/admin").prefix == "/api/admin"


@pytest.mark.parametrize(
    "url",
    [
        "ftp://host/x",
        "127.0.0.1:9000",
        "http://",
        "http://user:pass@host/x",
        "http://host/x?debug=1",
        "http://host/x#frag",
        "http://host:99999/x",
    ],
)
def test_bad_upstream_urls_are_rejected(url: str) -> None:
    with pytest.raises(ValidationError):
        route(upstream_url=url)


@pytest.mark.parametrize("name", ["Upper", "-leading", "has space", "", "x" * 65])
def test_bad_names_are_rejected(name: str) -> None:
    with pytest.raises(ValidationError):
        route(name=name)


@pytest.mark.parametrize("timeout", [0, -1, 301])
def test_timeout_bounds(timeout: float) -> None:
    with pytest.raises(ValidationError):
        route(timeout_seconds=timeout)


def test_route_survives_a_round_trip_through_its_own_json() -> None:
    """Database storage and admin GET-then-PUT both depend on this."""
    single = route()
    multi = ServiceRoute(name="m", prefix="/m", instances=[{"url": "http://a:1"}, {"url": "http://b:1", "weight": 2}])
    for original in (single, multi):
        assert ServiceRoute.model_validate(original.model_dump(mode="json")) == original


def test_upstream_url_and_instances_must_agree() -> None:
    with pytest.raises(ValidationError, match="exactly one"):
        route(instances=[{"url": "http://other:1"}])
