"""Request/correlation IDs, the access log, JSON logging and redaction (Brick 9)."""

import asyncio
import io
import json
import logging
import re

import pytest
from fastapi import APIRouter
from fastapi.testclient import TestClient

from core.app_factory import create_app
from core.logging import JsonFormatter, RequestContextFilter, build_logging_config, configure_logging
from core.redaction import REDACTED, redact, redact_text
from core.request_context import current_correlation_id, current_request_id, is_valid_id
from gateway.config import GatewaySettings


class Capture(logging.Handler):
    """Collects records (in the caller's thread) for assertions."""

    def __init__(self) -> None:
        super().__init__(logging.DEBUG)
        self.records: list[logging.LogRecord] = []
        self.addFilter(RequestContextFilter())

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record)


CAPTURED_LOGGERS = ("access", "tests.handler", "core.errors")


@pytest.fixture
def capture():
    # Attached to named loggers, not the root: building an app reconfigures
    # logging, which replaces the root's handlers.
    handler = Capture()
    loggers = [logging.getLogger(name) for name in CAPTURED_LOGGERS]
    previous = [logger.level for logger in loggers]
    for logger in loggers:
        logger.addHandler(handler)
        logger.setLevel(logging.DEBUG)
    yield handler
    for logger, level in zip(loggers, previous):
        logger.removeHandler(handler)
        logger.setLevel(level)


def _app() -> TestClient:
    router = APIRouter()
    log = logging.getLogger("tests.handler")

    @router.get("/work")
    async def work() -> dict:
        log.info("inside the handler")

        async def child() -> tuple:  # a task started by the request inherits its context
            return current_request_id(), current_correlation_id()

        return {"ids": await asyncio.create_task(child())}

    @router.get("/boom")
    async def boom() -> None:
        raise RuntimeError("kaboom")

    app = create_app(GatewaySettings(_env_file=None, environment="testing"), title="t", routers=[router])
    return TestClient(app, raise_server_exceptions=False)


HEX32 = re.compile(r"[0-9a-f]{32}")


def test_every_response_carries_a_fresh_request_id() -> None:
    with _app() as client:
        first, second = client.get("/work"), client.get("/work")
        missing = client.get("/nope")
        crashed = client.get("/boom")
    for response in (first, second, missing, crashed):
        assert HEX32.fullmatch(response.headers["x-request-id"])
        # Without a caller-supplied ID, the correlation ID is this request's ID.
        assert response.headers["x-correlation-id"] == response.headers["x-request-id"]
    assert first.headers["x-request-id"] != second.headers["x-request-id"]
    assert crashed.status_code == 500 and crashed.json()["error"]["request_id"] == crashed.headers["x-request-id"]


def test_ids_reach_tasks_started_by_the_request() -> None:
    with _app() as client:
        response = client.get("/work", headers={"X-Correlation-ID": "order-7"})
    assert response.json()["ids"] == [response.headers["x-request-id"], "order-7"]


@pytest.mark.parametrize(
    ("headers", "expected"),
    [
        ({"X-Correlation-ID": "checkout-2026.12:abc_1"}, "checkout-2026.12:abc_1"),
        ({"X-Request-ID": "client-req-1"}, "client-req-1"),  # adopted as the correlation ID
        ({"X-Correlation-ID": "a b"}, None),  # spaces: rejected
        ({"X-Correlation-ID": "x" * 129}, None),  # too long
        ({"X-Correlation-ID": '{"json":1}'}, None),  # log-injection characters
        ({"X-Correlation-ID": "-leading"}, None),
    ],
)
def test_caller_correlation_ids_are_validated(headers, expected) -> None:
    with _app() as client:
        response = client.get("/work", headers=headers)
    assert response.headers["x-correlation-id"] == (expected or response.headers["x-request-id"])
    # The request ID is always the service's own, never the caller's.
    assert HEX32.fullmatch(response.headers["x-request-id"])


def test_valid_id_rules() -> None:
    assert is_valid_id("abc") and is_valid_id("A1._:-z")
    assert not is_valid_id(None) and not is_valid_id("") and not is_valid_id("a\nb") and not is_valid_id("é")


def test_log_records_written_during_a_request_carry_its_ids(capture) -> None:
    with _app() as client:
        response = client.get("/work?token=SECRET", headers={"X-Correlation-ID": "trace-1"})
    [handler_record] = [r for r in capture.records if r.name == "tests.handler"]
    assert handler_record.request_id == response.headers["x-request-id"]
    assert handler_record.correlation_id == "trace-1"

    [access] = [r for r in capture.records if r.name == "access"]
    assert access.levelno == logging.INFO
    assert access.http["method"] == "GET"
    assert access.http["path"] == "/work"  # no query string: it can carry credentials
    assert access.http["status_code"] == 200
    assert access.http["duration_ms"] >= 0
    assert access.http["response_bytes"] > 0
    assert "SECRET" not in access.getMessage()


def test_failed_requests_are_logged_with_status_500(capture) -> None:
    with _app() as client:
        client.get("/boom")
    [access] = [r for r in capture.records if r.name == "access"]
    assert access.http["status_code"] == 500
    [error] = [r for r in capture.records if r.levelno == logging.ERROR]
    assert error.request_id == access.request_id  # the traceback can be found from the access line


def test_health_probes_are_logged_at_debug(capture) -> None:
    with _app() as client:
        client.get("/health")
    [access] = [r for r in capture.records if r.name == "access"]
    assert access.levelno == logging.DEBUG


def test_access_log_can_be_disabled(capture) -> None:
    app = create_app(GatewaySettings(_env_file=None, environment="testing", access_log_enabled=False), title="t")
    with TestClient(app) as client:
        response = client.get("/health")
    assert "x-request-id" in response.headers  # IDs still work
    assert not [r for r in capture.records if r.name == "access"]


# --- JSON format ------------------------------------------------------------------------


def _json_lines(log_format: str = "json") -> tuple[io.StringIO, logging.Logger]:
    config = build_logging_config("gateway", "DEBUG", log_format)
    stream = io.StringIO()
    config["handlers"]["console"]["stream"] = stream
    logging.config.dictConfig(config)
    return stream, logging.getLogger("tests.json")


def test_json_lines_have_the_standard_fields() -> None:
    stream, log = _json_lines()
    log.info("user %s signed in", "alice", extra={"login": {"method": "password", "attempt": 1}})
    record = json.loads(stream.getvalue().strip())
    assert record["level"] == "INFO"
    assert record["service"] == "gateway"
    assert record["logger"] == "tests.json"
    assert record["message"] == "user alice signed in"
    assert record["login"] == {"method": "password", "attempt": 1}
    assert re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z", record["timestamp"])
    assert "request_id" not in record  # outside a request


def test_json_exceptions_are_a_separate_field() -> None:
    stream, log = _json_lines()
    try:
        raise ValueError("bad value")
    except ValueError:
        log.exception("it failed")
    record = json.loads(stream.getvalue().strip())
    assert record["message"] == "it failed"
    assert "ValueError: bad value" in record["exception"]
    assert "\n" not in stream.getvalue().strip()  # still one line


def test_json_and_text_output_are_redacted() -> None:
    for log_format in ("json", "text"):
        stream, log = _json_lines(log_format)
        log.warning(
            "calling with Authorization: Bearer abc.def.ghi and key qk_k1234567_s3cr3tvalue",
            extra={"request_headers": {"authorization": "Bearer xyz", "accept": "json"}, "password": "hunter2"},
        )
        output = stream.getvalue()
        assert "abc.def.ghi" not in output and "s3cr3tvalue" not in output
        if log_format == "json":
            record = json.loads(output)
            assert record["password"] == REDACTED
            assert record["request_headers"] == {"authorization": REDACTED, "accept": "json"}
        assert "qk_k1234567_" in output  # the key id stays: it's not secret and helps debugging


def test_background_logging_keeps_request_ids_and_structure() -> None:
    """Context variables live in the caller's thread; the writer thread can't see them."""
    from core import logging as qk_logging
    from core.request_context import correlation_id_var, request_id_var

    stream = io.StringIO()
    configure_logging("gateway", "INFO", log_format="json")
    qk_logging._listener.handlers[0].setStream(stream)
    token_r, token_c = request_id_var.set("r" * 32), correlation_id_var.set("corr-1")
    try:
        try:
            raise KeyError("k")
        except KeyError:
            logging.getLogger("tests.bg").exception("failed %d times", 3, extra={"job": {"id": 7}})
    finally:
        request_id_var.reset(token_r)
        correlation_id_var.reset(token_c)
    qk_logging._stop_listener()  # drains the queue
    record = json.loads(stream.getvalue().strip())
    assert record["request_id"] == "r" * 32 and record["correlation_id"] == "corr-1"
    assert record["message"] == "failed 3 times"
    assert record["job"] == {"id": 7}
    assert "KeyError" in record["exception"]
    configure_logging("gateway", "INFO")


def test_log_format_auto_depends_on_environment() -> None:
    assert GatewaySettings(_env_file=None, environment="development").effective_log_format == "text"
    assert GatewaySettings(_env_file=None, environment="testing").effective_log_format == "text"
    staging = GatewaySettings(_env_file=None, environment="staging", jwt_secret_key="s" * 32,
                              database_url="postgresql+asyncpg://u:p@db/qk")
    assert staging.effective_log_format == "json"
    assert GatewaySettings(_env_file=None, log_format="JSON").effective_log_format == "json"


def test_json_formatter_never_fails_on_odd_extras() -> None:
    record = logging.LogRecord("x", logging.INFO, __file__, 1, "msg", None, None)
    record.weird = {1, 2}  # not JSON-serialisable as is
    record.obj = object()
    assert json.loads(JsonFormatter().format(record))["message"] == "msg"


# --- Redaction ----------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("text", "secret"),
    [
        ("Authorization: Bearer eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxIn0.sig", "eyJzdWIiOiIxIn0"),
        ("token eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxIn0.c2lnbmF0dXJl in text", "c2lnbmF0dXJl"),
        ("GET /x?api_key=topsecret&page=2", "topsecret"),
        ("GET /x?page=2&access_token=abc123", "abc123"),
        ("postgresql+asyncpg://queuingkong:dev-only-password@db:5432/qk", "dev-only-password"),
        ("X-API-Key: qk_ab12cd34_verysecretpart", "verysecretpart"),
        ("Basic dXNlcjpwYXNz", "dXNlcjpwYXNz"),
        # Found in Brick 11: no delimiter before the key (start of text, inside quotes or brackets)
        ("token=topsecret went wrong", "topsecret"),
        ('raise ValueError("password=hunter2")', "hunter2"),
        ("config {secret=s3cr3t, debug}", "s3cr3t"),
    ],
)
def test_secrets_are_removed_from_text(text, secret) -> None:
    cleaned = redact_text(text)
    assert secret not in cleaned
    assert REDACTED in cleaned


def test_redacting_twice_changes_nothing() -> None:
    once = redact_text("password=hunter2, {token=abc} Bearer xyz")
    assert redact_text(once) == once


def test_ordinary_text_is_untouched() -> None:
    text = "GET /api/users/42?page=2 returned 200 in 12ms (monkey=banana)"
    assert redact_text(text) == text


def test_mappings_are_redacted_by_key_recursively() -> None:
    data = {
        "username": "alice",
        "password": "hunter2",
        "nested": {"Client-Secret": "x", "items": [{"api_key": "y"}, "Bearer zzz"]},
        "api_key_id": "k123",  # an identifier, not a secret
        "token_id": "jti-1",
    }
    assert redact(data) == {
        "username": "alice",
        "password": REDACTED,
        "nested": {"Client-Secret": REDACTED, "items": [{"api_key": REDACTED}, f"Bearer {REDACTED}"]},
        "api_key_id": "k123",
        "token_id": "jti-1",
    }
