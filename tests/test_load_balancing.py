"""Strategies, instance state and health checks (unit level)."""

from collections import Counter

import httpx
import pytest

from gateway.load_balancing.health import HealthChecker, health_url
from gateway.load_balancing.pool import NoHealthyInstanceError, UpstreamPool
from gateway.load_balancing.strategies import LeastConnections, RoundRobin, SmoothWeightedRoundRobin
from gateway.routing.models import ServiceRoute, UpstreamInstance
from gateway.routing.registry import ServiceRegistry

A, B, C = (UpstreamInstance(url=f"http://{name}:9000/x") for name in "abc")


def no_load(_: UpstreamInstance) -> int:
    return 0


def route(*instances: UpstreamInstance, strategy: str = "round_robin", **extra) -> ServiceRoute:
    return ServiceRoute(
        name="svc",
        prefix="/svc",
        instances=[{"url": i.url, "weight": i.weight} for i in instances],
        load_balancing=strategy,
        **extra,
    )


def pool(**overrides) -> UpstreamPool:
    return UpstreamPool(**({"healthy_threshold": 2, "unhealthy_threshold": 2, "passive_checks": True} | overrides))


# --- Strategies ------------------------------------------------------------------------


def test_round_robin_cycles() -> None:
    rr = RoundRobin()
    assert [rr.pick([A, B, C], no_load).url[7] for _ in range(7)] == list("abcabca")


def test_smooth_weighted_round_robin_interleaves() -> None:
    heavy = UpstreamInstance(url="http://a:9000", weight=5)
    swrr = SmoothWeightedRoundRobin()
    sequence = "".join(swrr.pick([heavy, B, C], no_load).url[7] for _ in range(7))
    assert sequence == "aabacaa"  # nginx's documented sequence for 5:1:1, not "aaaaabc"


def test_weighted_distribution_is_exact_per_cycle() -> None:
    a3, b1 = UpstreamInstance(url="http://a:1", weight=3), UpstreamInstance(url="http://b:1", weight=1)
    swrr = SmoothWeightedRoundRobin()
    counts = Counter(swrr.pick([a3, b1], no_load).url for _ in range(400))
    assert counts == {"http://a:1": 300, "http://b:1": 100}


def test_weighted_instance_rejoining_does_not_get_a_burst() -> None:
    swrr = SmoothWeightedRoundRobin()
    for _ in range(5):
        swrr.pick([A, B], no_load)
    picks = [swrr.pick([A], no_load) for _ in range(10)]  # B is unhealthy for a while
    assert all(p is A for p in picks)
    back = "".join(swrr.pick([A, B], no_load).url[7] for _ in range(4))
    assert sorted(back) == list("aabb")  # B gets its fair share, not 10 catch-up picks


def test_least_connections_prefers_the_least_loaded() -> None:
    load = {A.url: 5, B.url: 1, C.url: 3}
    assert LeastConnections().pick([A, B, C], lambda i: load[i.url]) is B


def test_least_connections_accounts_for_weight() -> None:
    big = UpstreamInstance(url="http://big:1", weight=4)
    load = {big.url: 6, A.url: 2}  # 6/4 = 1.5 per unit vs 2/1 = 2
    assert LeastConnections().pick([big, A], lambda i: load[i.url]) is big


def test_least_connections_rotates_ties() -> None:
    lc = LeastConnections()
    assert [lc.pick([A, B, C], no_load).url[7] for _ in range(6)] == list("abcabc")


# --- Pool: selection and in-flight tracking -------------------------------------------------


def test_acquire_counts_in_flight_and_release_is_idempotent() -> None:
    p, r = pool(), route(A, B)
    lease = p.acquire(r)
    assert p.in_flight(r) == 1
    lease.release()
    lease.release()
    assert p.in_flight(r) == 0
    assert p.state("svc", lease.instance.url).total_requests == 1


def test_least_connections_through_the_pool() -> None:
    p, r = pool(), route(A, B, strategy="least_connections")
    held = p.acquire(r)  # one long request on the first instance
    assert p.acquire(r).instance is not held.instance


def test_unhealthy_instances_are_skipped() -> None:
    p, r = pool(unhealthy_threshold=1), route(A, B)
    p.record_check(r, A, ok=False)
    assert {p.acquire(r).instance.url for _ in range(4)} == {B.url}


def test_no_healthy_instances_raises() -> None:
    p, r = pool(unhealthy_threshold=1), route(A)
    p.record_check(r, A, ok=False)
    with pytest.raises(NoHealthyInstanceError):
        p.acquire(r)


def test_hysteresis_needs_consecutive_results() -> None:
    p, r = pool(healthy_threshold=2, unhealthy_threshold=3), route(A)
    state = p.state("svc", A.url)
    for ok in (False, False, True, False, False):  # a success resets the failure streak
        p.record_check(r, A, ok=ok)
    assert state.healthy
    p.record_check(r, A, ok=False)
    assert not state.healthy  # three in a row
    p.record_check(r, A, ok=True)
    assert not state.healthy  # one success is not enough to come back
    p.record_check(r, A, ok=True)
    assert state.healthy


def test_passive_failures_eject_only_when_active_checks_can_readmit() -> None:
    r = route(A, B)
    with_checks, without_checks = pool(unhealthy_threshold=2), pool(unhealthy_threshold=2, passive_checks=False)
    for p in (with_checks, without_checks):
        for _ in range(2):
            p.acquire(r)  # pick A or B
            p.record_passive_failure(r, A, "ConnectError")
    assert not with_checks.state("svc", A.url).healthy
    assert without_checks.state("svc", A.url).healthy


def test_lease_release_records_connection_failures() -> None:
    p, r = pool(unhealthy_threshold=1), route(A)
    p.acquire(r).release(connection_failed=True, error="connect_error")
    assert not p.state("svc", A.url).healthy
    assert p.state("svc", A.url).last_error == "request: connect_error"


def test_changing_a_route_resets_its_strategy() -> None:
    p = pool()
    first = route(A, B)
    assert p.acquire(first).instance == A
    assert p.acquire(route(A, C)).instance == A  # new instance list: fresh round robin


def test_prune_forgets_removed_routes() -> None:
    p, r = pool(), route(A)
    p.acquire(r)
    p.prune([])
    assert p.state("svc", A.url).total_requests == 0  # fresh state


def test_snapshot() -> None:
    p, r = pool(unhealthy_threshold=1), route(A, B)
    p.record_check(r, B, ok=False, error="HTTP 503")
    rows = {row["url"]: row for row in p.snapshot(r)}
    assert rows[A.url]["healthy"] and not rows[B.url]["healthy"]
    assert rows[B.url]["last_error"] == "HTTP 503"


# --- Active health checks ------------------------------------------------------------------------


def test_health_url_uses_the_instance_origin_and_route_path() -> None:
    r = route(A, health_check_path="/health/ready")
    assert health_url(A, r) == "http://a:9000/health/ready"


async def test_health_checker_marks_instances() -> None:
    statuses = {"a": 200, "b": 503}

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.host == "c":
            raise httpx.ConnectError("refused", request=request)
        assert request.url.path == "/health"
        assert request.headers["user-agent"].startswith("QueuingKong-HealthCheck")
        return httpx.Response(statuses[request.url.host])

    p, r = pool(unhealthy_threshold=1, healthy_threshold=1), route(A, B, C)
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        checker = HealthChecker(client, ServiceRegistry([r]), p, interval=60, timeout=1)
        await checker.run_once()

        assert [row["healthy"] for row in p.snapshot(r)] == [True, False, False]
        assert p.state("svc", B.url).last_error == "HTTP 503"
        assert p.state("svc", C.url).last_error == "ConnectError"

        statuses["b"] = 200  # B recovers
        await checker.run_once()
        assert p.state("svc", B.url).healthy


async def test_health_checker_start_and_stop() -> None:
    calls = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request.url.host)
        return httpx.Response(200)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        checker = HealthChecker(client, ServiceRegistry([route(A)]), pool(), interval=0.01, timeout=1)
        checker.start()
        import asyncio

        await asyncio.sleep(0.05)
        await checker.stop()
        count = len(calls)
        await asyncio.sleep(0.03)

    assert count >= 2  # it ran repeatedly
    assert len(calls) == count  # and really stopped
