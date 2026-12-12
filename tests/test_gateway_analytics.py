"""Brick 9 through the gateway: IDs end to end, usage records, analytics and audit APIs."""

import logging
import re

import httpx
import pytest

from conftest import ADMIN_USERNAME, login

ALICE = {"username": "alice", "password": "wonderland-key-01"}


def _flush(client) -> None:
    client.portal.call(client.app.state.usage.flush)


def _usage(client) -> list:
    _flush(client)
    return client.app.state.storage.usage.records


def _audit_events(client) -> list:
    return list(client.app.state.storage.audit.events)


class _Records(logging.Handler):
    def __init__(self) -> None:
        super().__init__(logging.DEBUG)
        self.records: list[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record)

    @property
    def text(self) -> str:
        return "\n".join(r.getMessage() + " " + repr(getattr(r, "audit", "")) for r in self.records)


@pytest.fixture
def audit_log_records():
    # On the "audit" logger itself: building an app reconfigures the root
    # logger, which would detach pytest's caplog handler.
    handler, logger = _Records(), logging.getLogger("audit")
    logger.addHandler(handler)
    yield handler
    logger.removeHandler(handler)


# --- IDs across the proxy ------------------------------------------------------------------


def test_correlation_id_is_forwarded_and_ids_are_the_gateways(make_gateway, make_recorder) -> None:
    recorder = make_recorder(lambda r: httpx.Response(200, json={}, headers={"X-Request-ID": "service-own-id"}))
    client = make_gateway(recorder)
    response = client.get("/api/users/1", headers={"X-Correlation-ID": "checkout-42", "X-Request-ID": "client-said"})

    upstream = recorder.last.headers
    assert upstream["x-correlation-id"] == "checkout-42"  # the service joins the same trace
    assert "x-request-id" not in upstream  # each service makes its own request ID
    assert response.headers["x-correlation-id"] == "checkout-42"
    # The upstream's own ID is replaced, not duplicated.
    assert response.headers.get_list("x-request-id") == [response.headers["x-request-id"]]
    assert re.fullmatch(r"[0-9a-f]{32}", response.headers["x-request-id"])


def test_invalid_correlation_id_is_not_forwarded(make_gateway, recorder) -> None:
    client = make_gateway(recorder)
    response = client.get("/api/users/1", headers={"X-Correlation-ID": "bad id\twith tab"})
    assert recorder.last.headers["x-correlation-id"] == response.headers["x-request-id"]


def test_correlation_id_reaches_a_real_service_and_back(proxied_gateway) -> None:
    response = proxied_gateway.get("/api/users", headers={"X-Correlation-ID": "e2e-1"})
    assert response.status_code == 200
    assert response.headers["x-correlation-id"] == "e2e-1"


# --- Usage records -----------------------------------------------------------------------


def test_usage_records_link_to_the_response_and_logs(make_gateway, recorder) -> None:
    client = make_gateway(recorder)
    response = client.get("/api/users/42?token=secret", headers={"X-Correlation-ID": "flow-9"})
    [record] = [r for r in _usage(client) if r.path.startswith("/api/users/42")]
    assert record.path == "/api/users/42"  # the query string is never stored
    assert record.endpoint == "/api/users/{id}"
    assert record.request_id == response.headers["x-request-id"]
    assert record.correlation_id == "flow-9"
    assert record.error_code is None
    assert record.user_id is not None  # the admin client's identity


@pytest.mark.parametrize(
    ("handler", "status", "code"),
    [
        (lambda r: httpx.Response(500, json={}), 500, "upstream_error"),
        (lambda r: (_ for _ in ()).throw(httpx.ConnectError("refused")), 502, "upstream_connect_error"),
        (lambda r: (_ for _ in ()).throw(httpx.ReadTimeout("slow")), 504, "upstream_timeout"),
        (lambda r: httpx.Response(404, json={}), 404, None),  # the service's own 4xx is not a gateway error
    ],
)
def test_failures_get_machine_readable_codes(make_gateway, make_recorder, handler, status, code) -> None:
    client = make_gateway(make_recorder(handler), retries_enabled=False, circuit_breakers_enabled=False)
    assert client.get("/api/users/1").status_code == status
    [record] = [r for r in _usage(client) if r.path == "/api/users/1"]
    assert (record.status_code, record.error_code) == (status, code)


def test_gateway_rejections_get_codes(make_gateway, recorder) -> None:
    client = make_gateway(recorder, as_admin=False)
    assert client.get("/api/users/1").status_code == 401
    assert client.get("/api/users/1", headers={"Authorization": "Bearer nope"}).status_code == 401
    assert client.get("/api/users/%2e%2e/admin").status_code == 400
    codes = [r.error_code for r in _usage(client)]
    assert codes == ["missing_credentials", "invalid_credentials", "unsafe_path"]


# --- Analytics API -------------------------------------------------------------------------


@pytest.fixture
def busy_gateway(make_gateway, make_recorder):
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(503 if request.url.path.endswith("/fail") else 200, json={})

    client = make_gateway(make_recorder(handler), retries_enabled=False, circuit_breakers_enabled=False)
    for path in ("/api/users/1", "/api/users/2", "/api/users/3", "/api/products/fail"):
        client.get(path, headers={"X-Correlation-ID": "busy-1"})
    _flush(client)
    return client


def test_analytics_endpoints(busy_gateway) -> None:
    client = busy_gateway
    summary = client.get("/admin/analytics/summary").json()
    assert summary["requests"] == 4 and summary["server_errors"] == 1 and summary["error_rate"] == 0.25

    endpoints = client.get("/admin/analytics/endpoints").json()
    assert [(e["endpoint"], e["requests"]) for e in endpoints] == [("/api/users/{id}", 3), ("/api/products/fail", 1)]

    statuses = client.get("/admin/analytics/status-codes").json()
    assert statuses["by_class"] == {"2xx": 3, "5xx": 1}

    [admin] = client.get("/admin/analytics/users").json()
    assert admin["username"] == ADMIN_USERNAME and admin["requests"] == 4
    assert client.get(f"/admin/analytics/users/{admin['user_id']}").json()["summary"]["requests"] == 4

    errors = client.get("/admin/analytics/errors").json()
    assert [(g["error_code"], g["status_code"]) for g in errors["groups"]] == [("upstream_error", 503)]
    assert errors["recent"][0]["path"] == "/api/products/fail"

    history = client.get("/admin/analytics/requests", params={"correlation_id": "busy-1", "limit": 3}).json()
    assert len(history["items"]) == 3 and history["next_before_id"] is not None
    older = client.get("/admin/analytics/requests",
                       params={"correlation_id": "busy-1", "before_id": history["next_before_id"]}).json()
    assert [i["path"] for i in older["items"]] == ["/api/users/1"] and older["next_before_id"] is None

    series = client.get("/admin/analytics/timeseries", params={"bucket": "hour"}).json()
    assert sum(b["requests"] for b in series) == 4
    assert len(series) in (24, 25)  # a 24-hour window may straddle 25 clock hours


def test_analytics_route_filter(busy_gateway) -> None:
    summary = busy_gateway.get("/admin/analytics/summary", params={"route": "product-service"}).json()
    assert summary["requests"] == 1


@pytest.mark.parametrize(
    ("params", "message"),
    [
        ({"since": "2026-12-02T00:00:00Z", "until": "2026-12-01T00:00:00Z"}, "'since' must be before 'until'"),
        ({"since": "2026-01-01T00:00:00Z", "until": "2026-12-01T00:00:00Z"}, "at most 31 days"),
    ],
)
def test_analytics_windows_are_validated(busy_gateway, params, message) -> None:
    response = busy_gateway.get("/admin/analytics/summary", params=params)
    assert response.status_code == 422 and message in response.json()["error"]["message"]


def test_timeseries_bucket_count_is_capped(busy_gateway) -> None:
    params = {"bucket": "minute", "since": "2026-11-01T00:00:00Z", "until": "2026-11-30T00:00:00Z"}
    assert busy_gateway.get("/admin/analytics/timeseries", params=params).status_code == 422


def test_users_see_only_their_own_usage(make_gateway, recorder) -> None:
    admin = make_gateway(recorder)
    admin.get("/api/users/1")  # the admin's traffic must not show up for alice
    assert admin.post("/auth/register", json=ALICE).status_code == 201
    alice = login(admin, ALICE["username"], ALICE["password"])
    admin.get("/api/products", headers=alice)
    admin.get("/api/products", headers=alice)
    _flush(admin)

    mine = admin.get("/auth/me/usage", headers=alice).json()
    assert mine["summary"]["requests"] == 2
    assert [e["endpoint"] for e in mine["top_endpoints"]] == ["/api/products"]
    assert admin.get("/admin/analytics/summary", headers=alice).status_code == 403


# --- Audit log -----------------------------------------------------------------------------


def test_logins_are_audited_without_passwords(make_gateway) -> None:
    client = make_gateway(as_admin=False)
    client.post("/auth/register", json=ALICE)
    client.post("/auth/token", json={"username": "alice", "password": "wrong-password-99"})
    client.post("/auth/token", json=ALICE)

    events = [(e.action, e.outcome, e.actor_username) for e in _audit_events(client)]
    assert events[-3:] == [
        ("auth.register", "success", "alice"),
        ("auth.login", "failure", "alice"),
        ("auth.login", "success", "alice"),
    ]
    assert "wrong-password-99" not in repr(_audit_events(client))
    assert ALICE["password"] not in repr(_audit_events(client))


def test_api_key_secrets_never_reach_the_audit_log(make_gateway, audit_log_records) -> None:
    client = make_gateway()
    created = client.post("/auth/api-keys", json={"name": "ci"}).json()
    client.delete(f"/auth/api-keys/{created['key_id']}")
    secret = created["api_key"]
    actions = [(e.action, e.target_id) for e in _audit_events(client)]
    assert ("api_key.create", created["key_id"]) in actions and ("api_key.revoke", created["key_id"]) in actions
    assert secret not in repr(_audit_events(client))
    assert secret not in audit_log_records.text and "api_key.create success" in audit_log_records.text


def test_admin_changes_are_audited_with_actor_and_request(make_gateway, recorder) -> None:
    client = make_gateway(recorder)
    client.post("/auth/register", json=ALICE)
    response = client.patch("/admin/users/alice", json={"disabled": True}, headers={"X-Correlation-ID": "ticket-7"})
    assert response.status_code == 200
    route = {"name": "extra", "prefix": "/api/extra", "upstream_url": "http://127.0.0.1:9999/x"}
    assert client.post("/admin/services", json=route).status_code == 201
    assert client.delete("/admin/services/extra").status_code == 204

    update = next(e for e in _audit_events(client) if e.action == "user.update")
    assert update.actor_username == ADMIN_USERNAME and update.target_type == "user"
    assert update.details == {"username": "alice", "disabled": True}
    assert update.request_id == response.headers["x-request-id"] and update.correlation_id == "ticket-7"
    assert update.client_ip is not None
    actions = [e.action for e in _audit_events(client)]
    assert actions[-2:] == ["service.create", "service.delete"]
    created = next(e for e in _audit_events(client) if e.action == "service.create")
    assert created.details["definition"]["prefix"] == "/api/extra"


def test_forbidden_admin_access_is_audited(make_gateway) -> None:
    client = make_gateway(as_admin=False)
    client.post("/auth/register", json=ALICE)
    alice = login(client, ALICE["username"], ALICE["password"])
    assert client.get("/admin/users", headers=alice).status_code == 403
    denied = _audit_events(client)[-1]
    assert (denied.action, denied.outcome, denied.actor_username) == ("authorization.denied", "denied", "alice")
    assert denied.details["path"] == "/admin/users"


def test_audit_api_filters_and_pages(make_gateway) -> None:
    client = make_gateway()
    client.post("/auth/register", json=ALICE)
    client.post("/auth/token", json={"username": "alice", "password": "wrong-password-99"})
    for _ in range(3):
        client.post("/auth/token", json=ALICE)

    failures = client.get("/admin/audit", params={"outcome": "failure"}).json()["items"]
    assert [(e["action"], e["actor_username"]) for e in failures] == [("auth.login", "alice")]

    logins = client.get("/admin/audit", params={"action": "auth.", "limit": 2}).json()
    assert [e["action"] for e in logins["items"]] == ["auth.login", "auth.login"]
    rest = client.get("/admin/audit", params={"action": "auth.", "before_id": logins["next_before_id"]}).json()
    assert {e["action"] for e in rest["items"]} == {"auth.login", "auth.register"}

    assert client.get("/admin/audit", params={"action": "bad action!"}).status_code == 422
    assert client.get("/admin/audit", headers={"Authorization": "Bearer x"}).status_code == 401


def test_a_failing_audit_store_does_not_fail_the_action(make_gateway, audit_log_records) -> None:
    client = make_gateway()

    async def broken(event) -> None:
        raise ConnectionError("database down")

    client.app.state.storage.audit.append = broken
    response = client.post("/auth/register", json=ALICE)
    assert response.status_code == 201  # the account exists; the audit write failed after it
    assert client.app.state.audit.failed_writes == 1
    [record] = [r for r in audit_log_records.records if r.levelno == logging.ERROR]
    assert "Audit event could not be stored" in record.getMessage()
    assert record.audit["action"] == "auth.register"  # the event is in the log instead


def test_audit_can_be_disabled(make_gateway) -> None:
    client = make_gateway(audit_log_enabled=False, as_admin=False)
    client.post("/auth/register", json=ALICE)
    assert _audit_events(client) == []


def test_in_process_services_do_not_overwrite_the_gateways_ids(proxied_gateway) -> None:
    """The service app runs in the gateway's task here; its IDs must not leak back."""
    response = proxied_gateway.get("/api/users", headers={"X-Correlation-ID": "e2e-2"})
    [record] = [r for r in _usage(proxied_gateway) if r.correlation_id == "e2e-2"]
    assert record.request_id == response.headers["x-request-id"]
