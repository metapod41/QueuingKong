import pytest

from gateway.routing.models import ServiceRoute
from gateway.routing.registry import RouteConflictError, RouteNotFoundError, ServiceRegistry

USERS = ServiceRoute(name="users", prefix="/api/users", upstream_url="http://users:8001/users")
USERS_ADMIN = ServiceRoute(name="users-admin", prefix="/api/users/admin", upstream_url="http://admin:9000")


def test_resolve_replaces_prefix_with_upstream_path() -> None:
    match = ServiceRegistry([USERS]).resolve("/api/users/7")

    assert match is not None
    assert match.route is USERS
    assert match.remainder == "/7"
    assert match.upstream_url == "http://users:8001/users/7"


def test_exact_prefix_maps_to_upstream_base() -> None:
    match = ServiceRegistry([USERS]).resolve("/api/users")
    assert match is not None and match.upstream_url == "http://users:8001/users"


def test_trailing_slash_is_preserved() -> None:
    match = ServiceRegistry([USERS]).resolve("/api/users/")
    assert match is not None and match.upstream_url == "http://users:8001/users/"


@pytest.mark.parametrize("path", ["/api/usersx", "/api/user", "/api", "/", "/other/api/users"])
def test_prefix_matches_whole_segments_only(path: str) -> None:
    assert ServiceRegistry([USERS]).resolve(path) is None


def test_longest_prefix_wins_regardless_of_registration_order() -> None:
    for routes in ([USERS, USERS_ADMIN], [USERS_ADMIN, USERS]):
        registry = ServiceRegistry(routes)
        assert registry.resolve("/api/users/admin/stats").route is USERS_ADMIN
        assert registry.resolve("/api/users/administrator").route is USERS
        assert registry.resolve("/api/users/7").route is USERS


def test_percent_encoding_in_remainder_is_kept() -> None:
    match = ServiceRegistry([USERS]).resolve("/api/users/a%2Fb")
    assert match is not None and match.upstream_url == "http://users:8001/users/a%2Fb"


def test_upstream_at_root_forwards_remainder_unchanged() -> None:
    root = ServiceRoute(name="root", prefix="/svc", upstream_url="http://svc:9000")
    assert ServiceRegistry([root]).resolve("/svc/health").upstream_url == "http://svc:9000/health"


def test_duplicate_name_is_a_conflict_unless_replacing() -> None:
    registry = ServiceRegistry([USERS])
    # Rebuilt, not model_copy(update=...): that skips validation, so the copy
    # would keep the old instances list.
    moved = ServiceRoute(name="users", prefix="/api/users", upstream_url="http://users-v2:8001/users")

    with pytest.raises(RouteConflictError):
        registry.register(moved)

    registry.register(moved, replace=True)
    assert registry.get("users") == moved
    assert registry.resolve("/api/users/1").upstream_url == "http://users-v2:8001/users/1"


def test_duplicate_prefix_under_another_name_is_a_conflict() -> None:
    registry = ServiceRegistry([USERS])
    clash = ServiceRoute(name="impostor", prefix="/api/users", upstream_url="http://evil:1")

    with pytest.raises(RouteConflictError, match="already used"):
        registry.register(clash)
    with pytest.raises(RouteConflictError):
        registry.register(clash, replace=True)  # replace only applies to the same name


def test_replace_can_change_a_routes_own_prefix() -> None:
    registry = ServiceRegistry([USERS])
    registry.register(USERS.model_copy(update={"prefix": "/v2/users"}), replace=True)

    assert registry.resolve("/api/users/1") is None
    assert registry.resolve("/v2/users/1") is not None


def test_deregister() -> None:
    registry = ServiceRegistry([USERS])
    assert registry.deregister("users") == USERS
    assert registry.resolve("/api/users") is None
    with pytest.raises(RouteNotFoundError):
        registry.deregister("users")


def test_list_is_sorted_by_prefix() -> None:
    registry = ServiceRegistry([USERS_ADMIN, USERS])
    assert [r.prefix for r in registry.list()] == ["/api/users", "/api/users/admin"]


def test_in_flight_match_is_unaffected_by_later_changes() -> None:
    registry = ServiceRegistry([USERS])
    match = registry.resolve("/api/users/1")
    registry.deregister("users")
    assert match is not None and match.upstream_url == "http://users:8001/users/1"
