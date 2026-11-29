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
    assert GatewaySettings(_env_file=None, environment="production").is_production
    assert not GatewaySettings(_env_file=None, environment="staging").is_production
