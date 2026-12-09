from pathlib import Path

import pytest
from pydantic import ValidationError

from gateway.config import GatewaySettings
from services.notification_service.config import NotificationServiceSettings
from services.product_service.config import ProductServiceSettings
from services.user_service.config import UserServiceSettings


@pytest.fixture(autouse=True)
def _clean_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    """Remove any real QueuingKong variables so defaults are observable."""
    import os

    prefixes = ("GATEWAY_", "USER_SERVICE_", "PRODUCT_SERVICE_", "NOTIFICATION_SERVICE_")
    for key in list(os.environ):
        if key.startswith(prefixes):
            monkeypatch.delenv(key)


@pytest.mark.parametrize(
    ("settings_cls", "service_name", "port"),
    [
        (GatewaySettings, "gateway", 8000),
        (UserServiceSettings, "user-service", 8001),
        (ProductServiceSettings, "product-service", 8002),
        (NotificationServiceSettings, "notification-service", 8003),
    ],
)
def test_defaults_give_each_application_a_distinct_port(settings_cls, service_name, port) -> None:
    settings = settings_cls(_env_file=None)
    assert settings.service_name == service_name
    assert settings.port == port
    assert settings.host == "127.0.0.1"
    assert settings.environment == "development"
    assert settings.log_level == "INFO"
    assert settings.reload is False


def test_environment_variables_override_defaults(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("GATEWAY_PORT", "9100")
    monkeypatch.setenv("GATEWAY_ENVIRONMENT", "staging")
    monkeypatch.setenv("GATEWAY_RELOAD", "true")
    monkeypatch.setenv("GATEWAY_JWT_SECRET_KEY", "s" * 32)  # required outside development/testing
    monkeypatch.setenv("GATEWAY_DATABASE_URL", "postgresql+asyncpg://u:p@db/qk")  # likewise

    settings = GatewaySettings(_env_file=None)

    assert settings.port == 9100
    assert settings.environment == "staging"
    assert settings.reload is True


def test_prefixes_isolate_applications(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("USER_SERVICE_PORT", "9201")

    assert UserServiceSettings(_env_file=None).port == 9201
    assert ProductServiceSettings(_env_file=None).port == 8002
    assert GatewaySettings(_env_file=None).port == 8000


def test_env_file_is_read_and_unrelated_keys_ignored(tmp_path: Path) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text("PRODUCT_SERVICE_PORT=9302\nGATEWAY_PORT=9000\nUNRELATED=1\n", encoding="utf-8")

    assert ProductServiceSettings(_env_file=env_file).port == 9302


def test_real_environment_beats_env_file(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text("GATEWAY_PORT=9000\n", encoding="utf-8")
    monkeypatch.setenv("GATEWAY_PORT", "9500")

    assert GatewaySettings(_env_file=env_file).port == 9500


def test_log_level_is_case_insensitive(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("GATEWAY_LOG_LEVEL", "debug")
    assert GatewaySettings(_env_file=None).log_level == "DEBUG"


@pytest.mark.parametrize(
    ("variable", "value"),
    [
        ("GATEWAY_PORT", "0"),
        ("GATEWAY_PORT", "70000"),
        ("GATEWAY_PORT", "not-a-number"),
        ("GATEWAY_ENVIRONMENT", "prod"),
        ("GATEWAY_LOG_LEVEL", "VERBOSE"),
    ],
)
def test_invalid_values_fail_fast(monkeypatch: pytest.MonkeyPatch, variable: str, value: str) -> None:
    monkeypatch.setenv(variable, value)
    with pytest.raises(ValidationError):
        GatewaySettings(_env_file=None)


def test_is_production() -> None:
    secret, db = "s" * 32, "postgresql+asyncpg://u:p@db/qk"
    assert GatewaySettings(_env_file=None, environment="production", jwt_secret_key=secret, database_url=db).is_production
    assert not GatewaySettings(_env_file=None, environment="staging", jwt_secret_key=secret, database_url=db).is_production


def test_gateway_has_default_routes_for_the_three_services() -> None:
    routes = {r.name: (r.prefix, r.upstream_url) for r in GatewaySettings(_env_file=None).services}
    assert routes == {
        "user-service": ("/api/users", "http://127.0.0.1:8001/users"),
        "product-service": ("/api/products", "http://127.0.0.1:8002/products"),
        "notification-service": ("/api/notifications", "http://127.0.0.1:8003/notifications"),
    }


def test_gateway_routes_can_be_set_as_json(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(
        "GATEWAY_SERVICES",
        '[{"name": "users", "prefix": "/u", "upstream_url": "http://users:8001", "timeout_seconds": 2.5}]',
    )
    [route] = GatewaySettings(_env_file=None).services
    assert (route.name, route.prefix, route.upstream_url, route.timeout_seconds) == (
        "users", "/u", "http://users:8001", 2.5,
    )


@pytest.mark.parametrize(
    "value",
    ["not json", '[{"name": "x", "prefix": "/admin", "upstream_url": "http://h"}]', '{"name": "x"}'],
)
def test_invalid_gateway_routes_fail_fast(monkeypatch: pytest.MonkeyPatch, value: str) -> None:
    monkeypatch.setenv("GATEWAY_SERVICES", value)
    with pytest.raises(Exception):  # SettingsError for bad JSON, ValidationError for bad routes
        GatewaySettings(_env_file=None)


def test_keepalive_pool_cannot_exceed_total_pool() -> None:
    with pytest.raises(ValidationError, match="keepalive"):
        GatewaySettings(_env_file=None, upstream_max_connections=10, upstream_max_keepalive_connections=20)


def test_duplicate_startup_routes_fail_fast() -> None:
    from gateway.main import build_app
    from gateway.routing.models import ServiceRoute
    from gateway.routing.registry import RouteConflictError

    a = ServiceRoute(name="a", prefix="/x", upstream_url="http://a")
    b = ServiceRoute(name="b", prefix="/x", upstream_url="http://b")
    with pytest.raises(RouteConflictError):
        build_app(GatewaySettings(_env_file=None, services=[a, b]))


def test_validation_errors_never_echo_secret_values(monkeypatch: pytest.MonkeyPatch) -> None:
    """A misconfigured gateway must not print its secrets while failing to start."""
    monkeypatch.setenv("GATEWAY_JWT_SECRET_KEY", "super-secret-signing-key-do-not-print-1234")
    monkeypatch.setenv("GATEWAY_BOOTSTRAP_ADMIN_USERNAME", "root")
    monkeypatch.setenv("GATEWAY_BOOTSTRAP_ADMIN_PASSWORD", "RootPasswordLeak-99")  # contains the username

    with pytest.raises(ValidationError) as excinfo:
        GatewaySettings(_env_file=None)

    message = str(excinfo.value)
    assert "must not contain the username" in message
    assert "RootPasswordLeak-99" not in message
    assert "super-secret-signing-key" not in message


def test_env_example_is_a_valid_configuration() -> None:
    """Copying .env.example to .env must give a gateway that starts."""
    from core.config import PROJECT_ROOT

    settings = GatewaySettings(_env_file=PROJECT_ROOT / ".env.example")
    assert settings.jwt_secret_key is None  # blank value means "unset", not ""
    assert settings.bootstrap_admin_username is None


def test_rate_limits_can_be_set_from_environment(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """Operators set rates as strings in env vars or .env, not as constructor arguments."""
    from gateway.rate_limiting.rates import Rate

    monkeypatch.setenv("GATEWAY_RATE_LIMIT_USER", "8/minute")
    env_file = tmp_path / ".env"
    env_file.write_text("GATEWAY_RATE_LIMIT_LOGIN_ACCOUNT=3/15m\n", encoding="utf-8")

    settings = GatewaySettings(_env_file=env_file)

    assert settings.rate_limit_user == Rate(8, 60)
    assert settings.rate_limit_login_account == Rate(3, 900)


def test_invalid_rate_in_environment_fails_fast(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("GATEWAY_RATE_LIMIT_USER", "lots/minute")
    with pytest.raises(ValidationError, match="invalid rate"):
        GatewaySettings(_env_file=None)
